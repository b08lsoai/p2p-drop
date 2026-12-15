#!/usr/bin/env bash
# Runs a transfer between two simulated homes behind separate NATs.
# Needs Linux with iproute2 and iptables, but no root: everything lives in
# temporary user and network namespaces that vanish on exit.
#
#   receiver 10.0.1.2 -- natA 203.0.113.11 --+
#                                            +-- internet -- server 203.0.113.1
#   sender   10.0.2.2 -- natB 203.0.113.12 --+
#
# Usage: scripts/nat-lab.sh [cone|symmetric] [cone|symmetric|same] [netem options]
#   NAT types of the receiver and the sender, for example:
#   scripts/nat-lab.sh cone symmetric delay 25ms loss 5%
# With "same" the sender sits in the LAN of the receiver, behind one router that
# does not support hairpinning.
# FILE_SIZE sets the file size in bytes, 1000000 by default.
# RELAY_LIMIT sets the relay limit of the server in MiB, 0 disables the relay.
set -euo pipefail

if [[ -z ${NAT_LAB_DIR:-} ]]; then
	cd "$(dirname "$0")/.."
	NAT_LAB_DIR=$(mktemp -d)
	export NAT_LAB_DIR
	trap 'rm -rf "$NAT_LAB_DIR"' EXIT
	go build -o "$NAT_LAB_DIR/p2p-drop" ./cmd/p2p-drop
	unshare --user --map-root-user --net --mount --pid --fork --kill-child \
		bash "$PWD/scripts/nat-lab.sh" "$@"
	exit
fi

receiver_nat=${1:-cone}
sender_nat=${2:-cone}
shift $(($# < 2 ? $# : 2))
netem=("$@")

mount -t tmpfs tmpfs /run
for ns in internet natA natB receiver sender; do
	ip netns add "$ns"
	ip -n "$ns" link set lo up
done
ip -n internet link add br0 type bridge
ip -n internet addr add 203.0.113.1/24 dev br0
ip -n internet link set br0 up

# home <client> <nat> <LAN prefix> <external address> <NAT type>
home() {
	local client=$1 nat=$2 lan=$3 external=$4 type=$5
	ip link add eth0 netns "$client" type veth peer name lan netns "$nat"
	ip link add wan netns "$nat" type veth peer name "to-$nat" netns internet
	ip -n internet link set "to-$nat" master br0 up
	ip -n "$client" addr add "$lan.2/24" dev eth0
	ip -n "$client" link set eth0 up
	ip -n "$client" route add default via "$lan.1"
	ip -n "$nat" addr add "$lan.1/24" dev lan
	ip -n "$nat" link set lan up
	ip -n "$nat" addr add "$external/24" dev wan
	ip -n "$nat" link set wan up
	ip netns exec "$nat" sysctl -qw net.ipv4.ip_forward=1

	# Plain MASQUERADE keeps the source port, so every destination sees the same
	# address. --random-fully picks a new port for each destination.
	local masquerade=(-j MASQUERADE)
	case $type in
	cone) ;;
	symmetric) masquerade+=(--random-fully) ;;
	*) echo "unknown NAT type: $type" >&2; exit 2 ;;
	esac
	ip netns exec "$nat" iptables -t nat -A POSTROUTING -o wan "${masquerade[@]}"
	# Like a home router: from outside, only replies get in. Dropping before
	# conntrack confirms the packet keeps early probes from taking the mapping.
	ip netns exec "$nat" iptables -P FORWARD DROP
	ip netns exec "$nat" iptables -A FORWARD -i lan -j ACCEPT
	ip netns exec "$nat" iptables -A FORWARD -m conntrack --ctstate ESTABLISHED,RELATED -j ACCEPT
	ip netns exec "$nat" iptables -A INPUT -i wan -m conntrack ! --ctstate ESTABLISHED,RELATED -j DROP
	if ((${#netem[@]})); then
		ip netns exec "$nat" tc qdisc add dev wan root netem "${netem[@]}"
	fi
}
home receiver natA 10.0.1 203.0.113.11 "$receiver_nat"
if [[ $sender_nat == same ]]; then
	# Turn the router's LAN port into a switch with both clients.
	ip -n natA link add sw type bridge
	ip -n natA addr flush dev lan
	ip -n natA link set lan master sw
	ip link add eth0 netns sender type veth peer name lan2 netns natA
	ip -n natA link set lan2 master sw up
	ip -n natA addr add 10.0.1.1/24 dev sw
	ip -n natA link set sw up
	ip netns exec natA iptables -I FORWARD -i sw -j ACCEPT
	ip -n sender addr add 10.0.1.3/24 dev eth0
	ip -n sender link set eth0 up
	ip -n sender route add default via 10.0.1.1
else
	home sender natB 10.0.2 203.0.113.12 "$sender_nat"
fi

cd "$NAT_LAB_DIR"
head -c "${FILE_SIZE:-1000000}" /dev/urandom >in.bin
echo "NAT: receiver $receiver_nat, sender $sender_nat; netem: ${netem[*]:-none}"
ip netns exec internet ./p2p-drop serve -listen 203.0.113.1:9000 ${RELAY_LIMIT:+-relay-limit "$RELAY_LIMIT"} &
sleep 0.3
ip netns exec receiver ./p2p-drop receive -server 203.0.113.1:9000 -out out.bin >receiver.log 2>&1 &
receiver=$!
for _ in {1..50}; do
	code=$(sed -n 's/^Code: //p' receiver.log)
	[[ -n $code ]] && break
	sleep 0.1
done

status=0
began=$(date +%s.%N)
ip netns exec sender ./p2p-drop send -server 203.0.113.1:9000 -code "$code" -file in.bin 2>&1 | sed 's/^/[sender]   /' || status=1
ended=$(date +%s.%N)
wait "$receiver" || status=1
sed 's/^/[receiver] /' receiver.log
if ((status == 0)) && cmp in.bin out.bin; then
	echo "OK: files match, $(awk "BEGIN{printf \"%.2f\", $ended - $began}") s"
else
	echo "FAILED"
	exit 1
fi

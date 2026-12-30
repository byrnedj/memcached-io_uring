#!/bin/bash
# zcrx-nic-setup.sh: prepare a network card for io_uring zero-copy receive, and undo it.
#
#   zcrx-nic-setup.sh on <interface> <server ip> <port> <first queue> [<queues>]
#   zcrx-nic-setup.sh off <interface>
#   zcrx-nic-setup.sh show <interface>
#
# "on" does what the server cannot do for itself:
#   - header/data split, so that packet payloads land in pages of their own (the server's
#     receive area) and headers stay in kernel memory; with mlx5 also hardware GRO, which
#     that driver's split mode is part of;
#   - the default RSS spread limited to the queues below <first queue>, so that no other
#     connection lands on a zero-copy queue: its data would be in the server's area, where
#     a plain read() cannot get at it (it fails with EFAULT);
#   - TCP connections to <server ip>:<port> steered to <queues> queues starting at
#     <first queue> (default 1): one flow rule, to the queue itself or, for several, to an
#     RSS context that spreads over them.
# Use the card's last queues: the ones above <first queue> + <queues> get no traffic at all.
# The server is then started with <interface>:<first queue> (one queue per worker thread).
#
# Changing these settings makes most drivers rebuild their receive queues: do it before the
# server starts, expect a short interruption of the link's traffic, and set interrupt
# affinities again afterwards if you had set them.
#
# "off" removes the rules and contexts that "on" added and puts the other settings back to
# what they were, from the record "on" left in $ZCRX_STATE_DIR (default /var/tmp).
# Stop the server first: a queue in use for zero-copy receive cannot be reconfigured.
#
# Tested with mlx5 (ConnectX-7) on Linux 7.2. Needs a recent ethtool and root.
set -u
cmd=${1:-}; i=${2:-}
[ -n "$cmd" ] && [ -n "$i" ] || { sed -n '2,6p' "$0"; exit 2; }
[ -d /sys/class/net/$i ] || { echo "no interface $i"; exit 1; }
rec=${ZCRX_STATE_DIR:-/var/tmp}/zcrx-nic-$i
drv=$(ethtool -i $i 2>/dev/null | awk '/^driver:/{print $2}')

feature() { ethtool -k $i | awk -v f="$1:" '$1 == f {print $2}'; }
split() { ethtool -g $i | awk -F: '/^TCP data split/{gsub(/[ \t]/, "", $2); print $2}'; }
state() {
  echo "driver: $drv"
  ethtool -k $i | grep -E "^(rx-gro-hw|ntuple-filters):"
  ethtool -g $i | grep -E "^(TCP data split|HDS thresh)" | tr -s '\t ' ' '
  ethtool -x $i | awk '/^ *[0-9]+:/{for (k = 2; k <= NF; k++) q[$k]++} END{n = 0; for (k in q) n++; print "queues in the default RSS table: " n}'
  ethtool -n $i 2>/dev/null | grep -E "Total|Filter|Action|Dest port|RSS Context" | tr -s '\t ' ' ' | tr '\n' ';'; echo
}

case "$cmd" in
on)
  ip=${3:-}; port=${4:-}; first=${5:-}; n=${6:-1}
  [ -n "$ip" ] && [ -n "$port" ] && [ -n "$first" ] || { echo "usage: $0 on <interface> <server ip> <port> <first queue> [<queues>]"; exit 2; }
  chans=$(ethtool -l $i | awk '/^Combined:/{c = $2} END{print c}')
  [ "$first" -ge 1 ] && [ $((first + n)) -le "$chans" ] || { echo "queues $first..$((first + n - 1)) do not fit: $i has $chans, and queue 0 has to stay with the default spread"; exit 1; }
  if [ ! -s $rec.before ]; then
    { echo "gro_hw=$(feature rx-gro-hw)"; echo "ntuple=$(feature ntuple-filters)"; echo "split=$(split)"; } > $rec.before || exit 1
    : > $rec.added
  fi
  flow=tcp4; case "$ip" in *:*) flow=tcp6 ;; esac
  if [ "$drv" = mlx5_core ]; then ethtool -K $i rx-gro-hw on || exit 1; fi
  ethtool -G $i tcp-data-split on || { echo "the driver cannot split headers from data: no zero-copy receive on $i"; exit 1; }
  ethtool -K $i ntuple on || exit 1
  ethtool -X $i equal $first || exit 1
  if [ "$n" -gt 1 ]; then
    ctx=$(ethtool -X $i context new start $first equal $n | grep -o -E '[0-9]+$')
    [ -n "$ctx" ] || { echo "could not create an RSS context"; exit 1; }
    echo "context $ctx" >> $rec.added
    out=$(ethtool -N $i flow-type $flow dst-ip $ip dst-port $port context $ctx) || exit 1
  else
    out=$(ethtool -N $i flow-type $flow dst-ip $ip dst-port $port action $first) || exit 1
  fi
  rule=$(echo "$out" | grep -o -E '[0-9]+$')
  [ -n "$rule" ] && echo "rule $rule" >> $rec.added
  state
  echo "start the server with $i:$first" ;;
off)
  [ -s $rec.before ] || { echo "no record of an earlier \"on\" for $i in $rec.before"; exit 1; }
  . $rec.before
  rc=0
  for r in $(awk '$1 == "rule"{print $2}' $rec.added); do ethtool -N $i delete $r || rc=1; done
  for c in $(awk '$1 == "context"{print $2}' $rec.added); do ethtool -X $i context $c delete || rc=1; done
  ethtool -X $i default || rc=1
  [ "$ntuple" = off ] && { ethtool -K $i ntuple off || rc=1; }
  # the split setting has to leave "on" before mlx5 lets hardware GRO go
  if [ "$split" != on ]; then ethtool -G $i tcp-data-split auto 2>/dev/null; fi
  if [ "$drv" = mlx5_core ] && [ "$gro_hw" = off ]; then ethtool -K $i rx-gro-hw off || rc=1; fi
  if [ "$split" = off ]; then ethtool -G $i tcp-data-split off 2>/dev/null; fi
  now="gro_hw=$(feature rx-gro-hw) ntuple=$(feature ntuple-filters) split=$(split)"
  if [ $rc = 0 ] && [ "$now" = "gro_hw=$gro_hw ntuple=$ntuple split=$split" ]; then
    rm -f $rec.before $rec.added
    echo "restored: $now"
  else
    echo "NOT fully restored: now $now, before gro_hw=$gro_hw ntuple=$ntuple split=$split (record kept in $rec.before)"
    exit 1
  fi ;;
show) state ;;
*) sed -n '2,6p' "$0"; exit 2 ;;
esac

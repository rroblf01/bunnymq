#!/bin/sh
# Plays the cluster scenario of cluster_diff.py against a 3-node RabbitMQ
# cluster, then a 3-node BunnyMQ cluster, stopping and starting nodes between
# its phases, and compares what both did. Everything runs in containers and
# is removed at the end. BUNNYMQ_IMAGE names an image to test instead of
# building one from this repository.
set -eu
cd "$(dirname "$0")"
if [ -z "${BUNNYMQ_IMAGE:-}" ]; then
    echo "building bunnymq:cluster-test from this repository"
    docker build -q -t bunnymq:cluster-test ../.. >/dev/null
fi
C="docker compose -p bunnymq-cluster-test"
cleanup() { $C --profile rabbitmq --profile bunnymq --profile compare down -v --remove-orphans >/dev/null 2>&1 || true; }
trap cleanup EXIT INT TERM
cleanup
rm -rf out && mkdir -p out
$C --profile rabbitmq build -q driver-r >/dev/null 2>&1

wait_for() { # file: waits for the driver to write it, unless it failed
    while [ ! -e "out/$1" ]; do
        if [ -z "$($C --profile "$target" ps -q --status running "$driver")" ] && [ ! -e "out/$1" ]; then
            $C --profile "$target" logs --no-log-prefix "$driver" | tail -30
            echo "the $target driver stopped before $1"
            exit 1
        fi
        sleep 1
    done
}

queues_cli() { # name args...: runs rabbitmq-queues on n1, keeping its output
    name=$1
    shift
    status=0
    $C --profile "$target" exec -T "${p}1" rabbitmq-queues "$@" >"out/$target.cli.$name" 2>&1 || status=$?
    echo "exit $status" >>"out/$target.cli.$name"
}

play() { # target profile prefix
    target=$1 p=$2 driver=driver-$2
    echo "== $target"
    # A node sometimes fails to start on a busy machine: show why and start
    # the cluster again before giving up.
    for attempt in 1 2 3; do
        if $C --profile "$target" up -d --wait "${p}1" "${p}2" "${p}3" >out/start.log 2>&1; then
            break
        fi
        echo "the $target nodes did not start (attempt $attempt):"
        tail -15 out/start.log
        for n in 1 2 3; do $C --profile "$target" logs --no-color --tail 15 "${p}$n" 2>&1 || true; done
        [ "$attempt" -lt 3 ] || exit 1
        $C --profile "$target" down -v --remove-orphans >/dev/null 2>&1 || true
    done
    $C --profile "$target" up -d "$driver" >/dev/null 2>&1
    wait_for "$target.ready-1"
    echo "   rabbitmq-queues"
    queues_cli p1_status quorum_status qq --formatter json
    queues_cli p1_status_missing quorum_status nope
    queues_cli p1_critical check_if_node_is_quorum_critical
    queues_cli p1_add_unknown add_member qq rabbit@n9
    queues_cli p1_delete_member delete_member qq rabbit@n3
    queues_cli p1_status_2 quorum_status qq --formatter json
    queues_cli p1_grow grow rabbit@n3 all
    queues_cli p1_status_3 quorum_status qq --formatter json
    queues_cli p1_rebalance rebalance quorum --formatter json
    echo "   stopping n2"
    $C --profile "$target" stop "${p}2" >/dev/null
    touch "out/$target.go-2"
    wait_for "$target.ready-2"
    queues_cli p2_critical check_if_node_is_quorum_critical
    queues_cli p2_critical_json check_if_node_is_quorum_critical --formatter json
    queues_cli p2_status quorum_status qq --formatter json
    queues_cli p2_shrink shrink rabbit@n2
    echo "   starting n2"
    $C --profile "$target" up -d --wait "${p}2" >/dev/null
    touch "out/$target.go-3"
    wait_for "$target.ready-3"
    echo "   stopping n2 and n3"
    $C --profile "$target" stop "${p}2" "${p}3" >/dev/null
    touch "out/$target.go-4"
    wait_for "$target.ready-4"
    $C --profile "$target" down -v >/dev/null 2>&1
}

play rabbitmq r
play bunnymq b
$C --profile compare run --rm compare

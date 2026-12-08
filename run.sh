#!/usr/bin/env bash
# Runs every scenario against one RabbitMQ image and writes
# results/<reported-version>.md.

set -o errexit
set -o nounset
set -o pipefail

script_dir="$(CDPATH='' cd "$(dirname "${BASH_SOURCE[0]}")" && pwd -P)"
readonly script_dir
cd "$script_dir"

export RABBITMQ_IMAGE="${RABBITMQ_IMAGE:-rabbitmq:4.3-management}"

tmp_out="$(mktemp)"
readonly tmp_out
cleanup()
{
    rm -f "$tmp_out"
    if [[ "${KEEP_RUNNING:-false}" != 'true' ]]
    then
        docker compose down --remove-orphans --volumes
    fi
}
trap cleanup EXIT

# A fresh pair of nodes for every run. The image declares a volume for
# /var/lib/rabbitmq, so remove it too, or state would carry over.
docker compose down --remove-orphans --volumes
docker compose pull rmq-upstream rmq-downstream
docker compose up --detach --wait rmq-upstream rmq-downstream
docker compose build client

# Federation links start asynchronously after boot.
links_running=false
for _ in $(seq 1 60)
do
    if docker compose exec -T -u rabbitmq rmq-downstream \
        rabbitmqctl -q federation_status --formatter json |
        jq -e 'length == 3 and all(.status == "running")' > /dev/null
    then
        links_running=true
        break
    fi
    sleep 1
done
if [[ "$links_running" != 'true' ]]
then
    echo 'error: federation links did not all reach "running" within 60 s' >&2
    docker compose exec -T -u rabbitmq rmq-downstream rabbitmqctl -q federation_status >&2 || true
    exit 1
fi

docker compose run --rm -T client > "$tmp_out"

links_json="$(docker compose exec -T -u rabbitmq rmq-upstream \
    rabbitmqctl -q list_connections protocol client_properties --formatter json |
    jq 'map(.cp = (.client_properties | map({(.[0]): .[2]}) | add))
        | map(select(.cp.connection_name // "" | startswith("Federation link")))
        | sort_by(.cp.connection_name)')"
readonly links_json
# One exchange federation link and two queue federation links, all 0.9.1.
if ! jq -e 'length == 3 and all(.protocol == [0,9,1])' <<< "$links_json" > /dev/null
then
    echo 'error: expected exactly 3 federation link connections, all AMQP 0.9.1, got:' >&2
    echo "$links_json" >&2
    exit 1
fi
link_rows="$(jq -r '.[] | "| \(.protocol | map(tostring) | join(".")) | \(.cp.product) \(.cp.version) | \(.cp.connection_name) |"' <<< "$links_json")"
readonly link_rows

{
    echo '## Federation link connections on the upstream node'
    echo
    # shellcheck disable=SC2016 # backticks are markdown, not command substitution
    echo 'From `rabbitmqctl list_connections protocol client_properties --formatter json` on `rmq-upstream`:'
    echo
    echo '| protocol | product | connection_name |'
    echo '|---|---|---|'
    echo "$link_rows"
    echo
    echo 'Image: `'"$RABBITMQ_IMAGE"'`'
} >> "$tmp_out"

version="$(docker compose exec -T -u rabbitmq rmq-upstream rabbitmqctl -q version | tr -d '\r')"
readonly version
downstream_version="$(docker compose exec -T -u rabbitmq rmq-downstream rabbitmqctl -q version | tr -d '\r')"
readonly downstream_version
if [[ -z "$version" || "$version" != "$downstream_version" ]]
then
    echo "error: upstream version '$version' and downstream version '$downstream_version' differ or are empty" >&2
    exit 1
fi
mkdir -p results
cp "$tmp_out" "results/$version.md"
echo "Wrote results/$version.md"

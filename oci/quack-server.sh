#!/bin/sh
# Runs a DuckDB Quack server with the DuckDB CLI, configured through environment variables (see README.md).
set -eu

log() {
	printf 'quack-server: %s\n' "$*" >&2
}

die() {
	log "error: $*"
	exit 1
}

sql_string() {
	printf "'%s'" "$(printf '%s' "$1" | sed "s/'/''/g")"
}

sql_bool() {
	case $(printf '%s' "$2" | tr '[:upper:]' '[:lower:]') in
	true | 1 | yes | on) echo true ;;
	false | 0 | no | off) echo false ;;
	*) die "$1 must be true or false, got '$2'" ;;
	esac
}

is_reserved() {
	case $1 in
	QUACK_LISTEN | QUACK_TOKEN | QUACK_TOKEN_FILE | QUACK_DISABLE_SSL | QUACK_ALLOW_OTHER_HOSTNAME | \
		QUACK_SSL_CERT_FILE | QUACK_SSL_KEY_FILE | QUACK_EXTENSION | QUACK_CLIENT_ID | \
		DUCKDB_CLI | DUCKDB_DATABASE | DUCKDB_ATTACH | DUCKDB_ALLOW_UNSIGNED_EXTENSIONS)
		return 0
		;;
	esac
	return 1
}

# Emits a SET GLOBAL for every non-reserved <PREFIX>_<NAME> variable; strip_prefix=true drops the prefix from the setting.
settings_sql() {
	prefix=$1
	strip_prefix=$2
	env | sed -n "s/^\(${prefix}_[A-Z0-9][A-Z0-9_]*\)=.*/\1/p" | sort -u | while read -r var; do
		if is_reserved "$var" || ! eval "[ \"\${$var+set}\" = set ]"; then
			continue
		fi
		value=
		eval "value=\$$var"
		name=$var
		if [ "$strip_prefix" = true ]; then
			name=${var#"${prefix}_"}
		fi
		name=$(printf '%s' "$name" | tr '[:upper:]' '[:lower:]')
		log "setting $name (from $var)"
		printf 'SET GLOBAL %s = %s;\n' "$name" "$(sql_string "$value")"
	done
}

attach_sql() {
	attached='
'
	set -f
	old_ifs=$IFS
	IFS=,
	for entry in ${DUCKDB_ATTACH:-}; do
		entry=${entry#"${entry%%[![:space:]]*}"}
		entry=${entry%"${entry##*[![:space:]]}"}
		if [ -z "$entry" ]; then
			continue
		fi
		case $entry in
		*[*?[]*) ;;
		*)
			attach_one "$entry"
			continue
			;;
		esac
		matched=false
		IFS=
		set +f
		for path in $entry; do
			if [ -e "$path" ]; then
				matched=true
				attach_one "$path"
			fi
		done
		set -f
		IFS=,
		if [ "$matched" = false ]; then
			log "warning: DUCKDB_ATTACH pattern '$entry' matches no files"
		fi
	done
	IFS=$old_ifs
	set +f
}

attach_one() {
	case $attached in
	*"
$1
"*) return ;;
	esac
	attached="$attached$1
"
	log "attaching $1"
	printf 'ATTACH %s;\n' "$(sql_string "$1")"
}

if [ -n "${QUACK_TOKEN_FILE:-}" ]; then
	if [ -n "${QUACK_TOKEN:-}" ]; then
		die "set QUACK_TOKEN or QUACK_TOKEN_FILE, not both"
	fi
	if [ ! -r "$QUACK_TOKEN_FILE" ]; then
		die "cannot read QUACK_TOKEN_FILE '$QUACK_TOKEN_FILE'"
	fi
	token=$(cat "$QUACK_TOKEN_FILE")
elif [ -n "${QUACK_TOKEN:-}" ]; then
	token=$QUACK_TOKEN
else
	die "QUACK_TOKEN or QUACK_TOKEN_FILE is required"
fi

if [ -z "${QUACK_DISABLE_SSL:-}" ]; then
	die "QUACK_DISABLE_SSL is required: 'true' serves plain HTTP, 'false' serves HTTPS"
fi
disable_ssl=$(sql_bool QUACK_DISABLE_SSL "$QUACK_DISABLE_SSL")
allow_other_hostname=$(sql_bool QUACK_ALLOW_OTHER_HOSTNAME "${QUACK_ALLOW_OTHER_HOSTNAME:-false}")
listen=${QUACK_LISTEN:-quack:localhost:9494}

serve="quack_serve($(sql_string "$listen"), token = $(sql_string "$token"), disable_ssl = $disable_ssl"
serve="$serve, allow_other_hostname = $allow_other_hostname"
if [ -n "${QUACK_SSL_CERT_FILE:-}${QUACK_SSL_KEY_FILE:-}" ]; then
	serve="$serve, ssl_cert_file = $(sql_string "${QUACK_SSL_CERT_FILE:-}")"
	serve="$serve, ssl_key_file = $(sql_string "${QUACK_SSL_KEY_FILE:-}")"
fi
serve="$serve)"

duckdb_settings=$(settings_sql DUCKDB true)
quack_settings=$(settings_sql QUACK false)
whoami_settings=$(settings_sql WHOAMI false)
attach=$(attach_sql)

# DUCKDB_* settings go before LOAD so they can affect it; the quack_* and whoami_* settings only exist after it.
sql=$(
	printf '%s\n' "$duckdb_settings"
	printf 'LOAD %s;\n' "$(sql_string "${QUACK_EXTENSION:-quack}")"
	printf '%s\n' "$quack_settings" "$whoami_settings" "$attach"
	printf 'SELECT listen_uri, listen_url FROM %s;\n' "$serve"
	if [ "$disable_ssl" = false ]; then
		printf "SELECT listen_uri, info['ssl_fingerprint'] AS ssl_fingerprint FROM quack_server_list();\n"
	fi
)

set -- -bail -init /dev/null
allow_unsigned=$(sql_bool DUCKDB_ALLOW_UNSIGNED_EXTENSIONS "${DUCKDB_ALLOW_UNSIGNED_EXTENSIONS:-false}")
if [ "$allow_unsigned" = true ]; then
	set -- "$@" -unsigned
fi
if [ -n "${DUCKDB_DATABASE:-}" ]; then
	set -- "$@" "$DUCKDB_DATABASE"
fi

# The SQL (including the token) goes through stdin rather than argv. Stdin is a FIFO held open read-write, so the
# CLI never sees EOF and keeps serving until it reads .quit.
fifo_dir=$(mktemp -d)
mkfifo -m 600 "$fifo_dir/stdin"
exec 3<>"$fifo_dir/stdin"
rm -r "$fifo_dir"

unset QUACK_TOKEN
"${DUCKDB_CLI:-duckdb}" "$@" <&3 3<&- &
pid=$!
trap 'printf ".quit\n" >&3' INT TERM
printf '%s\n' "$sql" >&3
unset sql serve token

status=0
wait "$pid" || status=$?
while kill -0 "$pid" 2>/dev/null; do
	status=0
	wait "$pid" || status=$?
done
exit "$status"

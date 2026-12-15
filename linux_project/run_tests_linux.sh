#!/bin/bash

set -u
ROOT=$(cd "$(dirname "$0")/.." && pwd)
SRC=$ROOT/linux_project
BIN=$SRC/bin
RUN=$ROOT/run_linux
RES=$ROOT/results
PORT=${PORT:-50707}

mkdir -p "$RES"
rm -rf "$RUN"
mkdir -p "$RUN"
exec > >(tee "$RES/linux_console.txt") 2>&1

PASS=0
FAIL=0
check() {
    local name=$1; shift
    if "$@"; then echo "CHECK PASS: $name"; PASS=$((PASS+1)); else echo "CHECK FAIL: $name"; FAIL=$((FAIL+1)); fi
}

wait_for() {
    local file=$1 pat=$2 t=${3:-5}
    local end=$((SECONDS + t))
    while [ $SECONDS -le $end ]; do
        grep -q -- "$pat" "$file" 2>/dev/null && return 0
        sleep 0.05
    done
    echo "   (тайм-аут: у $file немає '$pat')"
    return 1
}

declare -A FD CPID
DIR=""

start_broker() {
    DIR=$1
    mkdir -p "$DIR"
    "$BIN/broker" --port $PORT --dir "$DIR" > "$DIR/broker_console.txt" 2>&1 &
    BROKER=$!
    wait_for "$DIR/broker_console.txt" "listening" 5 || { cat "$DIR/broker_console.txt"; exit 1; }
    ARCHIVE=$(sed -n 's/.*archive_pid=\([0-9]*\).*/\1/p' "$DIR/broker_console.txt" | head -1)
    echo "broker PID=$BROKER, archive PID=$ARCHIVE"
}

stop_broker() {
    kill -TERM $BROKER 2>/dev/null
    wait $BROKER 2>/dev/null
    echo "broker exit code: $?"
    echo "----- broker_console.txt -----"
    cat "$DIR/broker_console.txt"
    echo "------------------------------"
}

start_client() {
    local id=$1
    mkfifo "$DIR/$id.in"
    ( for f in "${FD[@]}"; do eval "exec $f>&-"; done
      exec "$BIN/client" --port $PORT --id $id --dir "$DIR" < "$DIR/$id.in" > "$DIR/client_$id.txt" 2>&1 ) &
    CPID[$id]=$!
    exec {fdv}>"$DIR/$id.in"
    FD[$id]=$fdv
    wait_for "$DIR/client_$id.txt" "WELCOME;$id" 5
}

cmd() {
    local id=$1 c=$2 pat=$3
    local f="$DIR/client_$id.txt"
    local n=$(wc -l < "$f")
    echo "$c" >&${FD[$id]}
    local end=$((SECONDS + 12))
    while [ $SECONDS -le $end ]; do
        tail -n +$((n+1)) "$f" | grep -q -- "$pat" && { tail -n +$((n+1)) "$f" | grep -- "$pat" | head -1 | sed "s/^/   /"; return 0; }
        sleep 0.05
    done
    echo "   (тайм-аут: $id '$c' -> немає '$pat')"; tail -n +$((n+1)) "$f"
    return 1
}

close_client() {
    local id=$1
    eval "exec ${FD[$id]}>&-"
    wait ${CPID[$id]} 2>/dev/null
}

echo "===== Середовище ====="
uname -a
grep -m1 "model name" /proc/cpuinfo
echo "CPU cores: $(nproc)"
grep MemTotal /proc/meminfo
${CXX:-g++} --version | head -1
id -un
echo
echo "===== Збирання (make) ====="
make -C "$SRC" clean >/dev/null
make -C "$SRC" 2>&1 || { echo "BUILD FAILED"; exit 1; }
echo

echo "===== T1. IPC: три клієнти одночасно, PROBE через сервер і Archive ====="
start_broker "$RUN/main"
start_client A
start_client B
start_client C
echo "--- PID усіх процесів (broker, archive, A, B, C) ---"
ps -o pid,ppid,stat,comm -p $BROKER,$ARCHIVE,${CPID[A]},${CPID[B]},${CPID[C]}
check "T1 Archive — нащадок broker (PPID)" test "$(ps -o ppid= -p $ARCHIVE | tr -d ' ')" = "$BROKER"
check "T1 канали broker<->archive (pipe у /proc)" bash -c "ls -l /proc/$ARCHIVE/fd/0 /proc/$ARCHIVE/fd/1 | grep -c pipe | grep -q 2"
ls -l /proc/$ARCHIVE/fd/0 /proc/$ARCHIVE/fd/1 | sed 's/^/   /'
echo "--- TCP-з'єднання брокера (ss) ---"
ss -tnp 2>/dev/null | grep ":$PORT" | sed 's/^/   /'
check "T1 PROBE A" cmd A "PROBE tokA" "RES;[0-9]*;OK;PROBE;tokA"
check "T1 PROBE B" cmd B "PROBE tokB" "RES;[0-9]*;OK;PROBE;tokB"
check "T1 PROBE C" cmd C "PROBE tokC" "RES;[0-9]*;OK;PROBE;tokC"
echo

echo "===== T2. Контрольний сценарій варіанта 1 ====="
check "T2.1 A: SUB TEMP" cmd A "SUB TEMP" "OK;SUBSCRIBED;TEMP"
check "T2.1 B: SUB BUILD" cmd B "SUB BUILD" "OK;SUBSCRIBED;BUILD"
check "T2.1 A: SUB TEMP повторно (без дублювання)" cmd A "SUB TEMP" "OK;ALREADY;TEMP"
check "T2.1 C: PUB E1 TEMP 21" cmd C "PUB E1 TEMP 21" "OK;PUBLISHED;E1"
check "T2.1 C: PUB E2 BUILD OK" cmd C "PUB E2 BUILD OK" "OK;PUBLISHED;E2"
check "T2.1 C: PUB E3 TEMP 23" cmd C "PUB E3 TEMP 23" "OK;PUBLISHED;E3"
check "T2.2 A отримав E1 без POLL" wait_for "$RUN/main/client_A.txt" "EVT;EVENT;E1;TEMP;21"
check "T2.2 A отримав E3 без POLL" wait_for "$RUN/main/client_A.txt" "EVT;EVENT;E3;TEMP;23"
check "T2.2 B отримав E2" wait_for "$RUN/main/client_B.txt" "EVT;EVENT;E2;BUILD;OK"
check "T2.2 B не отримав TEMP-подій" bash -c "! grep -q 'EVT;EVENT;E[13]' '$RUN/main/client_B.txt'"
check "T2.2 A не отримав E2" bash -c "! grep -q 'EVT;EVENT;E2' '$RUN/main/client_A.txt'"
check "T2.2 порядок E1 перед E3 у A" bash -c "grep -o 'EVT;EVENT;E[13]' '$RUN/main/client_A.txt' | tr '\n' ' ' | grep -q 'E1 EVT;EVENT;E3'"
check "T2.3 A: UNSUB TEMP" cmd A "UNSUB TEMP" "OK;UNSUBSCRIBED;TEMP"
check "T2.3 C: PUB E4 TEMP 25 (delivered=0)" cmd C "PUB E4 TEMP 25" "OK;PUBLISHED;E4;delivered=0"
check "T2.3 C: повтор E2 -> DUPLICATE" cmd C "PUB E2 BUILD OK" "ERR;DUPLICATE"
check "T2.3 A не отримав E4" bash -c "! grep -q 'EVT;EVENT;E4' '$RUN/main/client_A.txt'"
check "T2.4 STATS: TEMP=3, BUILD=1" cmd C "STATS" "OK;TEMP=3,BUILD=1"
echo "--- events.csv (Archive) ---"
cat "$RUN/main/events.csv"
check "T2.4 events.csv: E1..E4 рівно по одному разу" bash -c "for e in E1 E2 E3 E4; do [ \$(cut -d, -f3 '$RUN/main/events.csv' | grep -cx \$e) -eq 1 ] || exit 1; done; [ \$(tail -n +2 '$RUN/main/events.csv' | wc -l) -eq 4 ]"
echo

echo "===== T3. Конкурентність ====="
check "T3 C: SUB TEMP" cmd C "SUB TEMP" "OK;SUBSCRIBED;TEMP"
echo "PUB E5 TEMP 30" >&${FD[A]}; echo "PUB E6 TEMP 31" >&${FD[B]}
check "T3 PROBE від C під час публікацій" cmd C "PROBE tokC2" "OK;PROBE;tokC2"
check "T3 A: E5 прийнято" wait_for "$RUN/main/client_A.txt" "OK;PUBLISHED;E5"
check "T3 B: E6 прийнято" wait_for "$RUN/main/client_B.txt" "OK;PUBLISHED;E6"
check "T3 C отримав E5" wait_for "$RUN/main/client_C.txt" "EVT;EVENT;E5;TEMP;30"
check "T3 C отримав E6" wait_for "$RUN/main/client_C.txt" "EVT;EVENT;E6;TEMP;31"
nA=$(wc -l < "$RUN/main/client_A.txt"); nB=$(wc -l < "$RUN/main/client_B.txt")
echo "PUB E7 BUILD race" >&${FD[A]}; echo "PUB E7 BUILD race" >&${FD[B]}
end=$((SECONDS + 10))
while [ $SECONDS -le $end ]; do
    tail -n +$((nA+1)) "$RUN/main/client_A.txt" | grep -q "<< RES;" && tail -n +$((nB+1)) "$RUN/main/client_B.txt" | grep -q "<< RES;" && break
    sleep 0.05
done
newAB=$( (tail -n +$((nA+1)) "$RUN/main/client_A.txt"; tail -n +$((nB+1)) "$RUN/main/client_B.txt") | grep "<< RES;")
echo "$newAB" | sed 's/^/   /'
okE7=$(echo "$newAB" | grep -c "OK;PUBLISHED;E7")
dupE7=$(echo "$newAB" | grep -c "ERR;DUPLICATE")
echo "   E7: OK=$okE7, DUPLICATE=$dupE7"
check "T3 гонка E7: рівно один OK і один DUPLICATE" test "$okE7" = 1 -a "$dupE7" = 1
check "T3 STATS: TEMP=5, BUILD=2" cmd C "STATS" "OK;TEMP=5,BUILD=2"
echo

echo "===== T4. Валідація ====="
check "T4 невідома команда" cmd A "FOO" "ERR;UNKNOWN_OP"
check "T4 невідома тема" cmd A "PUB E8 COLD 1" "ERR;NOT_FOUND"
check "T4 бракує аргументу" cmd A "PUB E8 TEMP" "ERR;BAD_REQUEST"
check "T4 недопустимий символ у value" cmd A "PUB E8 TEMP a,b" "ERR;BAD_REQUEST"
check "T4 UNSUB без підписки" cmd A "UNSUB BUILD" "ERR;BAD_STATE"
check "T4 рядок не за протоколом" cmd A "!raw hello world" "RES;0;ERR;BAD_REQUEST"
check "T4 повторний request_id" cmd A "!raw REQ;1;A;STATS" "RES;1;ERR;BAD_REQUEST"
echo "--- другий процес з ID A ---"
echo "" | "$BIN/client" --port $PORT --id A --dir "$RUN/main" > "$RUN/main/client_A_dup.txt" 2>&1
cat "$RUN/main/client_A_dup.txt" | sed 's/^/   /'
check "T4 повторний ID A -> DUPLICATE" grep -q "ERR;DUPLICATE" "$RUN/main/client_A_dup.txt"
check "T4 сеанс A працює далі" cmd A "PROBE alive" "OK;PROBE;alive"
echo

echo "===== T5. Розрив з'єднання без QUIT ====="
nb=$(wc -l < "$RUN/main/broker_console.txt")
echo "!drop" >&${FD[B]}
wait ${CPID[B]} 2>/dev/null
check "T5 broker виявив EOF B" wait_for "$RUN/main/broker_console.txt" "B connection lost: EOF"
check "T5 підписка B звільнена" cmd C "STATS" "SUBS=C:TEMP$"
check "T5 PUB BUILD після розриву: delivered=0" cmd C "PUB E8 BUILD x" "OK;PUBLISHED;E8;delivered=0"
check "T5 A працює далі" cmd A "PROBE afterB" "OK;PROBE;afterB"
check "T5 ID B знову вільний" bash -c "echo 'STATS' | '$BIN/client' --port $PORT --id B --dir '$RUN/main' > '$RUN/main/client_B2.txt' 2>&1; grep -q 'WELCOME;B' '$RUN/main/client_B2.txt'"
close_client A
close_client C
echo "--- клієнт A (повний вивід) ---"; cat "$RUN/main/client_A.txt"
echo "--- клієнт B ---"; cat "$RUN/main/client_B.txt"
echo "--- клієнт C ---"; cat "$RUN/main/client_C.txt"
stop_broker
check "T5 Archive завершився коректно (code=0)" grep -q "archive pid=$ARCHIVE exited code=0" "$RUN/main/broker_console.txt"
echo

echo "===== T6. Завершення помічника Archive ====="
start_broker "$RUN/t6"
start_client A
check "T6 PROBE до завершення" cmd A "PROBE before" "OK;PROBE;before"
echo "kill -TERM $ARCHIVE (власний процес Archive)"
kill -TERM $ARCHIVE
check "T6 broker зафіксував завершення Archive" wait_for "$RUN/t6/broker_console.txt" "killed by signal 15"
check "T6 PROBE -> HELPER_ERROR" cmd A "PROBE after" "ERR;HELPER_ERROR"
check "T6 PUB -> HELPER_ERROR" cmd A "PUB E1 TEMP 1" "ERR;HELPER_ERROR"
check "T6 STATS (безпечна операція) працює" cmd A "STATS" "OK;TEMP=0,BUILD=0"
check "T6 DIAG: archive=dead" cmd A "DIAG" "archive=dead"
close_client A
cat "$RUN/t6/client_A.txt"
stop_broker
echo

echo "===== T7. Навантаження: 1, 5, 10 клієнтів x 50 PROBE (3 повтори) ====="
rm -f "$RES/linux_t7.csv"
start_broker "$RUN/t7"
for rep in 1 2 3; do
    for n in 1 5 10; do
        check "T7 повтор $rep, N=$n" "$BIN/client" --port "$PORT" --load "$n" --count 50 --csv "$RES/linux_t7.csv"
    done
done
stop_broker
echo "--- linux_t7.csv ---"
cat "$RES/linux_t7.csv"
check "T7 CSV: три коректні серії для кожного N" awk -F, '
    NR == 1 { next }
    NF != 8 || ($1 != 1 && $1 != 5 && $1 != 10) ||
        $2 != 50 * $1 || $3 != 0 || $4 <= 0 || $5 < 0 ||
        $6 <= 0 || $7 < 0 || $8 <= 0 { invalid = 1 }
    { count[$1]++ }
    END { exit (invalid || NR != 10 || count[1] != 3 || count[5] != 3 || count[10] != 3) }
' "$RES/linux_t7.csv"
echo

rm -rf "$RES/linux_run"
cp -r "$RUN" "$RES/linux_run"
find "$RES/linux_run" -name "*.in" -delete
echo "===== Підсумок: PASS=$PASS FAIL=$FAIL ====="
[ "$FAIL" -eq 0 ]

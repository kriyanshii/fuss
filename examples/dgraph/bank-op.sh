#!/bin/sh
set -eu

op=$1
alpha="http://$2"
shift 2

request() {
  content_type=$1
  endpoint=$2
  shift 2
  curl --noproxy '*' -fsS -H "Content-Type: $content_type" \
    --data-binary @- "$@" "$alpha/$endpoint"
}

read_all() {
  request application/dql query "$@" <<'DQL' |
{ accounts(func: has(bank_balance)) { k bank_balance } }
DQL
    jq -ce '
      select((.errors | length) == 0) | .data.accounts
      | select(type == "array")
      | select((map(.k) | unique | length) == length)
      | map({key: .k, value: .bank_balance}) | from_entries
    '
}

case "$op" in
  init)
    request application/dql alter --max-time 2 <<'DQL' |
bank_balance: int .
DQL
      jq -e '(.errors | length) == 0 and .data.code == "Success"' >/dev/null
    # Readiness can retry after a lost response. A committed seed transaction
    # leaves all five accounts present and makes subsequent attempts no-ops.
    request application/rdf 'mutate?commitNow=true' --max-time 2 <<'DQL' |
upsert {
  query {
    accounts as var(func: eq(k, ["a0", "a1", "a2", "a3", "a4"]))
  }
  mutation @if(eq(len(accounts), 0)) {
    set {
      _:a0 <k> "a0" .
      _:a0 <bank_balance> "100" .
      _:a1 <k> "a1" .
      _:a1 <bank_balance> "100" .
      _:a2 <k> "a2" .
      _:a2 <bank_balance> "100" .
      _:a3 <k> "a3" .
      _:a3 <bank_balance> "100" .
      _:a4 <k> "a4" .
      _:a4 <bank_balance> "100" .
    }
  }
}
DQL
      jq -e '(.errors | length) == 0 and .data.code == "Success"' >/dev/null
    read_all --max-time 2 |
      jq -e '. == {a0: 100, a1: 100, a2: 100, a3: 100, a4: 100}' >/dev/null
    ;;
  transfer)
    from=$1
    to=$2
    amount=$3
    case "$from:$to:$amount" in
      a[0-4]:a[0-4]:[1-5]) ;;
      *) exit 1 ;;
    esac
    [ "$from" != "$to" ]

    # Both balances and the overdraft guard come from the upsert's snapshot.
    # The response includes the query rows even when the guard skips the write.
    request application/rdf 'mutate?commitNow=true' <<DQL |
upsert {
  query {
    source(func: eq(k, "$from")) @filter(ge(bank_balance, $amount)) {
      src as uid
      old_src as bank_balance
      debit as math(old_src - $amount)
    }
    destination(func: eq(k, "$to")) @filter(has(bank_balance)) {
      dst as uid
      old_dst as bank_balance
      credit as math(old_dst + $amount)
    }
  }
  mutation @if(eq(len(src), 1) AND eq(len(dst), 1)) {
    set {
      uid(src) <bank_balance> val(debit) .
      uid(dst) <bank_balance> val(credit) .
    }
  }
}
DQL
      jq -e '
        select((.errors | length) == 0 and .data.code == "Success")
        | (.data.queries // .data)
        | (.source | length) == 1 and (.destination | length) == 1
      ' >/dev/null
    ;;
  read_all)
    read_all
    ;;
  *) exit 1 ;;
esac

#!/usr/bin/env bash
# Walks through duplicates, concurrency and the DLQ against a running stack (docker compose up --build).
set -euo pipefail
API=${API:-http://localhost:8080}
INV="inv-$(date +%s)"

step() { printf '\n\033[1m== %s\033[0m\n' "$1"; }
post() { curl -s -X POST "$API$1" -H 'Content-Type: application/json' -d "$2"; echo; }

step "Create invoice $INV for 1000.00 INR (amounts are in paise)"
post /invoices "{\"invoiceId\":\"$INV\",\"currency\":\"INR\",\"amountDue\":100000}"

step "Send the SAME payment event 3 times (simulates SQS redelivery / client retries)"
for _ in 1 2 3; do
  post /payments "{\"eventId\":\"evt-$INV-1\",\"invoiceId\":\"$INV\",\"amount\":30000,\"currency\":\"INR\"}" >/dev/null
done

step "Send 14 different payments of 50.00 at once (concurrent consumers, one invoice)"
for i in $(seq 1 14); do
  post /payments "{\"invoiceId\":\"$INV\",\"amount\":5000,\"currency\":\"INR\"}" >/dev/null &
done
wait
sleep 5

step "Invoice: expect amountPaid 100000 (300.00 once + 14 x 50.00), status PAID, version 15"
curl -s "$API/invoices/$INV"; echo

step "Send a payment for an invoice that does not exist yet (poison message)"
LATE="late-$(date +%s)"
post /payments "{\"invoiceId\":\"$LATE\",\"amount\":25000,\"currency\":\"INR\"}" >/dev/null
echo "Waiting for 3 failed attempts, then SQS moves it to the DLQ..."
sleep 25
curl -s "$API/stats"; echo

step "Create the missing invoice, then redrive the DLQ"
post /invoices "{\"invoiceId\":\"$LATE\",\"currency\":\"INR\",\"amountDue\":25000}"
post /admin/dlq/redrive '{}'
sleep 5
curl -s "$API/invoices/$LATE"; echo

step "Final stats"
curl -s "$API/stats"; echo

#!/usr/bin/env python3
"""Replay a payment request with the SAME order ID through RabbitMQ HTTP management API."""
import base64
import json
import time
import urllib.request
import uuid
from integration import call, wait_order

user = 'replay-' + uuid.uuid4().hex[:12]
assert call('POST', '/api/accounts', {'userId': user})[0] == 201
assert call('POST', f'/api/accounts/{user}/topups', {'amount': 10000})[0] == 200
status, order = call('POST', '/api/orders', {'userId': user, 'amount': 2500})
assert status == 202
wait_order(order['id'], user, 'PAID')
body = {'OrderId': order['id'], 'UserId': user, 'Amount': 2500}
payload = {'properties': {'delivery_mode': 2, 'message_id': str(uuid.uuid4())},
           'routing_key': 'payment.requested', 'payload': json.dumps(body), 'payload_encoding': 'string'}
req = urllib.request.Request('http://localhost:15672/api/exchanges/%2F/market/publish',
    data=json.dumps(payload).encode(), method='POST',
    headers={'Content-Type': 'application/json',
             'Authorization': 'Basic ' + base64.b64encode(b'market:market_local').decode()})
with urllib.request.urlopen(req, timeout=10) as response:
    assert json.load(response)['routed'] is True
# Duplicate has a DIFFERENT broker message ID but the same business order ID.
time.sleep(3)
assert call('GET', f'/api/accounts/{user}')[1]['balance'] == 7500
print('PASS: duplicate payment message did not debit account twice')

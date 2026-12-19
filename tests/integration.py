#!/usr/bin/env python3
"""End-to-end tests using Python standard library. Requires running docker compose stack."""
import concurrent.futures
import json
import time
import urllib.error
import urllib.request
import uuid

BASE = 'http://localhost:8080'

def call(method, path, body=None):
    data = json.dumps(body).encode() if body is not None else None
    request = urllib.request.Request(BASE + path, data=data, method=method,
                                     headers={'Content-Type': 'application/json'})
    try:
        with urllib.request.urlopen(request, timeout=15) as response:
            return response.status, json.load(response)
    except urllib.error.HTTPError as error:
        return error.code, json.load(error) if error.headers.get('Content-Type', '').startswith('application/json') else None

def wait_order(order_id, user, expected):
    for _ in range(80):
        code, result = call('GET', f'/api/orders/{order_id}?userId={user}')
        assert code == 200, (code, result)
        if result['status'] != 'PENDING':
            assert result['status'] == expected, result
            return result
        time.sleep(.25)
    raise AssertionError('Order stayed PENDING')

def main():
    user = 'integration-' + uuid.uuid4().hex[:12]
    assert call('GET', '/health')[0] == 200
    assert call('POST', '/api/accounts', {'userId': user})[0] == 201
    assert call('POST', '/api/accounts', {'userId': user})[0] == 409
    assert call('POST', f'/api/accounts/{user}/topups', {'amount': 10000})[0] == 200
    code, order = call('POST', '/api/orders', {'userId': user, 'amount': 2500})
    assert code == 202, (code, order)
    wait_order(order['id'], user, 'PAID')
    assert call('GET', f'/api/accounts/{user}')[1]['balance'] == 7500
    code, order2 = call('POST', '/api/orders', {'userId': user, 'amount': 9000})
    assert code == 202
    assert wait_order(order2['id'], user, 'FAILED')['reason'] == 'INSUFFICIENT_FUNDS'
    assert call('GET', f'/api/accounts/{user}')[1]['balance'] == 7500
    code, orders = call('GET', f'/api/orders?userId={user}')
    assert code == 200 and len(orders) == 2
    assert call('GET', f'/api/orders/{order["id"]}?userId=other')[0] == 404
    assert call('POST', '/api/orders', {'userId': user, 'amount': -1})[0] == 400
    # Concurrent requests: PostgreSQL row-level locking must prevent overspending.
    with concurrent.futures.ThreadPoolExecutor(max_workers=12) as pool:
        responses = list(pool.map(lambda _: call('POST', '/api/orders', {'userId': user, 'amount': 1000}), range(12)))
    assert all(status == 202 for status, _ in responses), responses
    outcomes = []
    for _, item in responses:
        for _ in range(80):
            _, result = call('GET', f'/api/orders/{item["id"]}?userId={user}')
            if result['status'] != 'PENDING':
                outcomes.append(result)
                break
            time.sleep(.25)
        else:
            raise AssertionError('Concurrent order stuck')
    paid = sum(o['status'] == 'PAID' for o in outcomes)
    assert paid == 7, (paid, outcomes)
    assert sum(o['status'] == 'FAILED' for o in outcomes) == 5
    assert call('GET', f'/api/accounts/{user}')[1]['balance'] == 500
    print('PASS: accounts, topups, successful/failed payments, ownership, validation, concurrent debits')
    print('NOTE: duplicate-message test is in tests/replay.py')

if __name__ == '__main__':
    main()

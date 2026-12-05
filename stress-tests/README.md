# Stress-test reports

Raw output of `stress_test` against a 3-server cluster, November 2025. Each file is one run, named by
its number of requests (early runs also start with the date and time of the run).

| Folder | Scenario | Runs |
|---|---|---|
| [`lb-no-faults/`](lb-no-faults/) | Load balancing on, no faults | 10 |
| [`no-lb/`](no-lb/) | Load balancing off (`server_No_load_Balancing`) | 10 |
| [`lb-with-fault-injection/`](lb-with-fault-injection/) | Load balancing on, servers crashed during the run | 10 |
| [`peak/`](peak/) | Peak run, load balancing on, 100 threads | 1 |
| [`early-runs/`](early-runs/) | First trial runs while the setup was being tuned | 17 |

## Every run except the early ones

| Folder | File | Requests | Success | Average response |
|---|---|---|---|---|
| lb-no-faults | [`00100-requests.txt`](lb-no-faults/00100-requests.txt) | 100 | 100.00% | 4.1 s |
| lb-no-faults | [`00200-requests.txt`](lb-no-faults/00200-requests.txt) | 200 | 100.00% | 6.9 s |
| lb-no-faults | [`00300-requests.txt`](lb-no-faults/00300-requests.txt) | 300 | 100.00% | 9.9 s |
| lb-no-faults | [`00400-requests.txt`](lb-no-faults/00400-requests.txt) | 400 | 99.75% | 30.4 s |
| lb-no-faults | [`00500-requests.txt`](lb-no-faults/00500-requests.txt) | 500 | 100.00% | 21.0 s |
| lb-no-faults | [`00600-requests.txt`](lb-no-faults/00600-requests.txt) | 600 | 99.33% | 40.8 s |
| lb-no-faults | [`00700-requests.txt`](lb-no-faults/00700-requests.txt) | 700 | 100.00% | 26.6 s |
| lb-no-faults | [`00800-requests.txt`](lb-no-faults/00800-requests.txt) | 800 | 100.00% | 57.4 s |
| lb-no-faults | [`00900-requests.txt`](lb-no-faults/00900-requests.txt) | 900 | 100.00% | 72.0 s |
| lb-no-faults | [`01000-requests.txt`](lb-no-faults/01000-requests.txt) | 1,000 | 100.00% | 86.3 s |
| no-lb | [`00100-requests.txt`](no-lb/00100-requests.txt) | 100 | 100.00% | 3.9 s |
| no-lb | [`00200-requests.txt`](no-lb/00200-requests.txt) | 200 | 100.00% | 9.9 s |
| no-lb | [`00300-requests.txt`](no-lb/00300-requests.txt) | 300 | 100.00% | 11.1 s |
| no-lb | [`00400-requests.txt`](no-lb/00400-requests.txt) | 400 | 100.00% | 15.2 s |
| no-lb | [`00500-requests.txt`](no-lb/00500-requests.txt) | 500 | 100.00% | 18.6 s |
| no-lb | [`00600-requests.txt`](no-lb/00600-requests.txt) | 600 | 81.50% | 24.9 s |
| no-lb | [`00700-requests.txt`](no-lb/00700-requests.txt) | 700 | 100.00% | 28.0 s |
| no-lb | [`00800-requests.txt`](no-lb/00800-requests.txt) | 800 | 100.00% | 30.8 s |
| no-lb | [`00900-requests.txt`](no-lb/00900-requests.txt) | 900 | 100.00% | 33.1 s |
| no-lb | [`01000-requests.txt`](no-lb/01000-requests.txt) | 1,000 | 100.00% | 40.3 s |
| lb-with-fault-injection | [`00100-requests.txt`](lb-with-fault-injection/00100-requests.txt) | 100 | 90.00% | 4.8 s |
| lb-with-fault-injection | [`00200-requests.txt`](lb-with-fault-injection/00200-requests.txt) | 200 | 86.50% | 11.1 s |
| lb-with-fault-injection | [`00300-requests.txt`](lb-with-fault-injection/00300-requests.txt) | 300 | 84.00% | 37.6 s |
| lb-with-fault-injection | [`00400-requests.txt`](lb-with-fault-injection/00400-requests.txt) | 400 | 76.00% | 44.4 s |
| lb-with-fault-injection | [`00500-requests.txt`](lb-with-fault-injection/00500-requests.txt) | 500 | 91.00% | 20.1 s |
| lb-with-fault-injection | [`00600-requests.txt`](lb-with-fault-injection/00600-requests.txt) | 600 | 67.83% | 107.0 s |
| lb-with-fault-injection | [`00700-requests.txt`](lb-with-fault-injection/00700-requests.txt) | 700 | 72.29% | 61.8 s |
| lb-with-fault-injection | [`00800-requests.txt`](lb-with-fault-injection/00800-requests.txt) | 800 | 62.00% | 276.7 s |
| lb-with-fault-injection | [`00900-requests.txt`](lb-with-fault-injection/00900-requests.txt) | 900 | 68.56% | 313.7 s |
| lb-with-fault-injection | [`01000-requests.txt`](lb-with-fault-injection/01000-requests.txt) | 1,000 | 93.80% | 215.7 s |
| peak | [`10000-requests-100-threads.txt`](peak/10000-requests-100-threads.txt) | 10,000 | 98.07% | 44.8 s |

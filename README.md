## Rest API set up to ingest data from Benchling API

Created a REST API set up to ingest data from Benchling API and store it in Bronze layer as raw data.

The data in Bronze layer will then be processed using Pydantic and moved to Silver layer.

Additionally, a Queuing service is set up with ARQ to process incoming requests and move it to Silver layer with Token-Bucket rate limiting.

I have also implemented a Blocking Wait strategy. When the worker detects that the Token Bucket is empty, it enters a backoff loop. It doesn't crash or drop the job; it simply waits for the Refill Service to replenish the tokens. This ensures we maximize our throughput without ever violating the vendor's API contract.

![Backing off](/Screenshot%202026-03-18%20at%2010.09.14 PM.png "Back-off and refill strategy")

## Commands to test:
```docker compose up --build``` - Build new image

```docker compose up -d``` - Runs docker in the background

```for i in {1..10}; do curl -X POST "http://localhost:8000/sync/exp_$i"; done``` - Make 10 API calls continuously. Each will be synchronously processed by the workers

```docker compose logs -f worker``` - Shows the worker logs
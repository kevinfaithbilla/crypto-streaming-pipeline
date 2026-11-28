.PHONY: up down logs report optimize test lint fmt clean

up:          ## start the whole pipeline locally (one command)
	docker compose up -d --build
	@echo "Dashboard: http://localhost:8501   Spark UI: http://localhost:4040"

down:        ## stop containers (data in ./data is kept)
	docker compose down

logs:
	docker compose logs -f --tail=50 producer spark

report:      ## stop the producer, let Spark drain for 60 s, then print measured results
	docker compose stop producer
	sleep 60
	docker compose stop spark
	docker compose run --rm spark python -m streaming.tools report | tee results.md

optimize:    ## compact small files in the Delta tables (run while stopped)
	docker compose run --rm spark python -m streaming.tools optimize

test:        ## unit + streaming tests (parquet lake; CI also runs them on Delta)
	python -m pytest -q

lint:
	ruff check .

clean:       ## stop and delete all local data, checkpoints and topics
	docker compose down -v
	rm -rf data/lake data/checkpoints

install:
	pip install -r requirements.txt

test:
	python -m pytest tests/ -q

demo:
	python main.py demo

consumer:
	python main.py consumer

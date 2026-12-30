FROM python:3.12-slim
COPY node.py /app/node.py
CMD ["python", "-u", "/app/node.py"]

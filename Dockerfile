FROM python:3.14-slim
WORKDIR /app
COPY worker_core.py probe_once.py app.py ./
ENV PORT=7860
ENV PYTHONUNBUFFERED=1
EXPOSE 7860
CMD ["python3", "app.py"]

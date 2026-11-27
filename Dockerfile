FROM python:3.12-slim
WORKDIR /app
ENV PYTHONUNBUFFERED=1 PYTHONDONTWRITEBYTECODE=1
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY app/ /app/
RUN useradd --uid 10001 --create-home student
USER 10001
ENTRYPOINT ["python", "/app/skills_job.py"]

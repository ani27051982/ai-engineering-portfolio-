FROM python:3.13-slim

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt

COPY evalh ./evalh
COPY suites ./suites
COPY baselines ./baselines
COPY examples ./examples

RUN useradd --create-home --uid 10001 app && chown -R app:app /app
USER app

# A CLI, not a server: no port and no healthcheck. Override the command to run other suites.
ENTRYPOINT ["python", "-m", "evalh"]
CMD ["run", "suites/support_agent.yaml", "--target", "demo", "--out", "reports", "--baseline", "baselines/support_agent.json"]

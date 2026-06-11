# ── Stage 1: Build ──
FROM python:3.12-slim AS builder

WORKDIR /app

COPY requirements.txt .
RUN pip install --no-cache-dir --user -r requirements.txt

COPY . .
RUN pip install --no-cache-dir --user .

# ── Stage 2: Production ──
FROM python:3.12-slim AS production

# Security: non-root user
RUN addgroup --gid 1001 logagent && \
    adduser --uid 1001 --ingroup logagent --disabled-password --gecos "" logagent

WORKDIR /app

# Copy installed packages from builder
COPY --from=builder /root/.local /home/logagent/.local

# Copy application source
COPY --from=builder /app/src ./src
COPY --from=builder /app/config.yaml /etc/log-shipping-agent/config.yaml
COPY --from=builder /app/setup.py .

# Ensure data and pid directories exist
RUN mkdir -p /var/lib/log-shipping-agent /var/run && \
    chown -R logagent:logagent /var/lib/log-shipping-agent /var/run

USER logagent
ENV PATH=/home/logagent/.local/bin:$PATH
ENV PYTHONUNBUFFERED=1

EXPOSE 9700

HEALTHCHECK --interval=30s --timeout=3s --start-period=10s --retries=3 \
    CMD python -c "import httpx; r = httpx.get('http://localhost:9700/health', timeout=2); exit(0 if r.status_code == 200 else 1)" || exit 1

CMD ["log-shipping-agent", "-c", "/etc/log-shipping-agent/config.yaml"]

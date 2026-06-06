# ApeWisdom social-mention MCP connector — for public hosting (Render / Fly / Cloud Run).
FROM python:3.12-slim
WORKDIR /app
COPY requirements.txt .
RUN pip install --no-cache-dir -r requirements.txt
COPY server.py .
ENV MCP_TRANSPORT=http HOST=0.0.0.0
# No API key needed for ApeWisdom. Optional courtesy/config vars:
#   APEWISDOM_USER_AGENT="you@example.com (research)"
#   APEWISDOM_FILTER="all-stocks"   (default board)
# PORT is injected by the host; the server binds to it automatically.
CMD ["python", "server.py"]

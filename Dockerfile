FROM python:3.11-slim

WORKDIR /app
ENV PYTHONUNBUFFERED=1 \
    TZ=Asia/Shanghai

# 零第三方依赖，只需要标准库
COPY proxy-check.py core.py server.py gateway.py entrypoint.sh ./
COPY static ./static

RUN chmod +x /app/entrypoint.sh && mkdir -p /app/data

EXPOSE 8787 10808

HEALTHCHECK --interval=30s --timeout=5s --start-period=10s --retries=3 \
    CMD python3 -c "import urllib.request,sys; sys.exit(0 if urllib.request.urlopen('http://127.0.0.1:8787/health',timeout=4).status==200 else 1)"

CMD ["/app/entrypoint.sh"]

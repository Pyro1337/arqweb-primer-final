FROM python:3.12-alpine
RUN adduser -D -u 1001 stub
WORKDIR /app
COPY stub.py .
USER stub
EXPOSE 3000
HEALTHCHECK --interval=5s --timeout=2s --retries=5 CMD wget -qO- http://127.0.0.1:3000/api/v1/version || exit 1
CMD ["python", "stub.py"]

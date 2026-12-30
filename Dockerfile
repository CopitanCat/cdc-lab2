FROM python:3.12-slim

WORKDIR /app

# Copy project files
COPY . .

# Expose HTTP port
EXPOSE 8000

# Start the server
CMD ["python", "-u", "node.py"]

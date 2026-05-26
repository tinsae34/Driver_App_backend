# Use an official Python runtime as a parent image
FROM python:3.11-slim

# Set environment variables
ENV PYTHONDONTWRITEBYTECODE=1
ENV PYTHONUNBUFFERED=1
ENV PORT=8080

# Create and set the working directory
WORKDIR /app

# Install system dependencies required for gevent and building packages
RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential \
    && rm -rf /var/lib/apt/lists/*

# Copy only the requirements file first to leverage Docker cache
COPY requirements.txt /app/

# Install Python dependencies
RUN pip install --no-cache-dir -r requirements.txt

# Now copy the rest of the application code
COPY . /app/

# Create a non-root user for security and run the app as that user
RUN addgroup --system appgroup && adduser --system appuser --ingroup appgroup
USER appuser

# Expose the port the app runs on
EXPOSE 8080

# Command to run the application using Gunicorn and Gevent
CMD ["gunicorn", "-c", "gunicorn.config.py", "main:app"]

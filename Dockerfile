# Use a lightweight Node runtime
FROM node:20-alpine

# Create app directory
WORKDIR /app

# Copy dependency files first (better Docker layer caching)
COPY package*.json ./

# Install dependencies
RUN npm install --production

# Copy source code
COPY src ./src
COPY README.md ./

# Expose service port
EXPOSE 3000

# Start the server
CMD ["node", "src/server.js"]
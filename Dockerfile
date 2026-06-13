FROM node:24-slim

WORKDIR /app

# Install deps first for better layer caching.
COPY package.json ./
RUN npm install --omit=dev

# App source (seed/load/tests are mounted or copied as needed).
COPY src ./src

CMD ["node", "src/index.js"]

FROM node:24-slim

WORKDIR /app

# Install deps first for better layer caching.
COPY package.json ./
RUN npm install --omit=dev

# App source. Copy everything runnable so the image is self-contained (the
# compose tool services also bind-mount the project for live iteration).
COPY src ./src
COPY seed ./seed
COPY load ./load
COPY tests ./tests
COPY db ./db

CMD ["node", "src/index.js"]

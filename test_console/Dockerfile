FROM node:24-alpine
WORKDIR /app
COPY server.mjs index.html console.js styles.css ./
USER node
CMD ["node","server.mjs"]

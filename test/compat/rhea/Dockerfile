FROM node:22-alpine
WORKDIR /app
RUN npm init -y >/dev/null 2>&1 && npm install --silent rhea@3.0.1
COPY test.js /app/test.js
CMD ["node", "/app/test.js"]

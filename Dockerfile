FROM node:22-alpine
WORKDIR /app
COPY server/package.json server/
RUN cd server && npm install --omit=dev
COPY server server
COPY public public
ENV NODE_ENV=production PORT=8080
EXPOSE 8080
USER node
CMD ["node","server/index.js"]

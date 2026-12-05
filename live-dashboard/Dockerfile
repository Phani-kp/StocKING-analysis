FROM node:22-alpine
WORKDIR /app
COPY package.json server.mjs ./
COPY public ./public
ENV NODE_ENV=production PORT=8787
# Pass your password at run time: docker run -e SITE_PASSWORD=... -p 8787:8787 live-tape
EXPOSE 8787
CMD ["node", "server.mjs"]

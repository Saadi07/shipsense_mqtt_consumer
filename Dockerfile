FROM node:23-alpine3.20

WORKDIR /app

RUN mkdir envs

COPY package*.json ./

RUN npm install

COPY . .

CMD ["npm","run","prod"]
FROM node:20-alpine

WORKDIR /app

# Copy package files first (cache layer optimization)
COPY package.json package-lock.json* ./

RUN npm install

COPY . .

EXPOSE 5173

CMD ["npm", "run", "dev", "--", "--host", "0.0.0.0"]

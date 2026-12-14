FROM nginx:1.27-alpine

COPY dashboard/nginx.conf /etc/nginx/conf.d/default.conf
COPY dashboard/index.html /usr/share/nginx/html/index.html
COPY dashboard/app.js /usr/share/nginx/html/app.js
COPY dashboard/styles.css /usr/share/nginx/html/styles.css

EXPOSE 80

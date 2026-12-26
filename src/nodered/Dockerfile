FROM nodered/node-red:4.0.9

# Installer Node-RED Dashboard 2.0 (FlowFuse, Vue 3 + Vuetify) dans le runtime Node-RED
RUN npm install --no-audit --no-fund @flowfuse/node-red-dashboard

COPY settings.js /data/settings.js
COPY flows.json /data/flows.json

EXPOSE 1880

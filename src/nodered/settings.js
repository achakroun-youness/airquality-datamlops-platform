module.exports = {
    flowFile: 'flows.json',
    flowFilePretty: true,
    uiPort: process.env.PORT || 1880,
    diagnostics: {
        enabled: true,
        ui: true,
    },
    runtimeState: {
        enabled: false,
        ui: false,
    },
    logging: {
        console: {
            level: "info",
            metrics: false,
            audit: false
        }
    },
    editorTheme: {
        page: {
            title: "EAYY — Air Quality Node-RED"
        },
        projects: {
            enabled: false
        }
    },
    functionGlobalContext: {
        os: require('os'),
        fs: require('fs'),
        http: require('http')
    },
    exportGlobalContextKeys: false
};

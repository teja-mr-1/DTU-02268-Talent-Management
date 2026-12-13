module.exports = {
  '/api/**': {
    target: 'https://repository.dcrgraphs.net',
    secure: true,
    changeOrigin: true,
    configure(proxy) {
      proxy.on('proxyRes', (response) => {
        // Let Angular display authentication errors without a native browser dialog.
        delete response.headers['www-authenticate'];
      });
    },
  },
};

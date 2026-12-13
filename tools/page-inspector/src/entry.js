if (/^\/runs(\/|$)/.test(location.pathname)) import('./explorer.jsx')
else import('./main.jsx')

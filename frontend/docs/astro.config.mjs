// @ts-check
import { defineConfig } from 'astro/config';
import starlight from '@astrojs/starlight';

// https://astro.build/config
export default defineConfig({
	integrations: [
		starlight({
			title: 'UltraKV Docs',
			description: 'Portal de documentación para desarrolladores de UltraKV: guías, API Reference, drivers y benchmarks.',
			defaultLocale: 'root',
			locales: {
				root: { label: 'Español', lang: 'es' },
			},
			customCss: ['./src/styles/custom.css'],
			head: [
				{
					tag: 'script',
					attrs: { type: 'module' },
					content: `
(function () {
  function makeToggle(cfg) {
    var KEY = cfg.key;
    var DESKTOP = window.matchMedia('(min-width: 72em)');
    function apply(collapsed) {
      document.documentElement.classList.toggle(cfg.cls, collapsed);
      try { localStorage.setItem(KEY, collapsed ? '1' : '0'); } catch (e) {}
    }
    function restore() {
      if (!DESKTOP.matches) return;
      var saved = null;
      try { saved = localStorage.getItem(KEY); } catch (e) {}
      apply(saved === '1');
    }
    function init() {
      if (document.getElementById(cfg.id)) return;
      var btn = document.createElement('button');
      btn.id = cfg.id;
      btn.type = 'button';
      btn.setAttribute('aria-label', cfg.label);
      btn.title = cfg.label;
      btn.innerHTML = '<span aria-hidden="true"></span>';
      btn.addEventListener('click', function () {
        apply(!document.documentElement.classList.contains(cfg.cls));
      });
      document.body.appendChild(btn);
      restore();
    }
    document.addEventListener('DOMContentLoaded', init);
    DESKTOP.addEventListener('change', function (e) {
      if (e.matches) { restore(); } else { document.documentElement.classList.remove(cfg.cls); }
    });
  }
  makeToggle({ id: 'ultrakv-sidebar-toggle', key: 'ultrakv:sidebar-collapsed', cls: 'ultrakv-sidebar-collapsed', label: 'Mostrar u ocultar el menú lateral' });
  makeToggle({ id: 'ultrakv-right-sidebar-toggle', key: 'ultrakv:right-sidebar-collapsed', cls: 'ultrakv-right-collapsed', label: 'Mostrar u ocultar el índice de la página' });
})();`,
				},
			],
			social: [{ icon: 'github', label: 'GitHub', href: 'https://github.com/' }],
			sidebar: [
				{
					label: 'Getting Started',
					items: [
						{ label: 'Instalación y compilación', slug: 'getting-started/instalacion' },
						{ label: 'Configuración rápida', slug: 'getting-started/configuracion' },
					],
				},
				{
					label: 'Core Concepts',
					items: [
						{ label: 'Arquitectura del motor', slug: 'core-concepts/arquitectura' },
						{ label: 'Gestión de memoria RAM', slug: 'core-concepts/memoria' },
					],
				},
				{
					label: 'API Reference',
					items: [
						{ label: 'Comandos', slug: 'api-reference/comandos' },
						{ label: 'Protocolo', slug: 'api-reference/protocolo' },
					],
				},
				{
					label: 'Drivers & Client Libraries',
					items: [
						{ label: 'Rust', slug: 'drivers/rust' },
						{ label: 'Python', slug: 'drivers/python' },
						{ label: 'Node.js / TypeScript', slug: 'drivers/nodejs' },
						{ label: 'Go', slug: 'drivers/go' },
					],
				},
				{
					label: 'Benchmarks & Performance',
					items: [
						{ label: 'Reportes', slug: 'benchmarks' },
						{
							label: 'UltraKV vs Redis',
							items: [
								{ label: 'Resumen', slug: 'benchmarks/ultrakv-vs-redis' },
								{ label: 'GET', slug: 'benchmarks/ultrakv-vs-redis/get' },
								{ label: 'PUT', slug: 'benchmarks/ultrakv-vs-redis/put' },
								{ label: 'TTL', slug: 'benchmarks/ultrakv-vs-redis/ttl' },
								{ label: 'DELETE', slug: 'benchmarks/ultrakv-vs-redis/delete' },
							],
						},
						{
							label: 'UltraKV vs Valkey',
							items: [
								{ label: 'Resumen', slug: 'benchmarks/ultrakv-vs-valkey' },
								{ label: 'GET', slug: 'benchmarks/ultrakv-vs-valkey/get' },
								{ label: 'PUT', slug: 'benchmarks/ultrakv-vs-valkey/put' },
							],
						},
						{
							label: 'UltraKV vs Dragonfly',
							items: [
								{ label: 'Resumen', slug: 'benchmarks/ultrakv-vs-dragonfly' },
								{ label: 'GET', slug: 'benchmarks/ultrakv-vs-dragonfly/get' },
								{ label: 'PUT', slug: 'benchmarks/ultrakv-vs-dragonfly/put' },
							],
						},
					],
				},
			],
		}),
	],
});

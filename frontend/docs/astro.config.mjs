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
					items: [{ label: 'Reportes', slug: 'benchmarks/reportes' }],
				},
			],
		}),
	],
});

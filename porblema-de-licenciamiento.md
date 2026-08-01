# Estrategia de Licenciamiento de UltraKV

Estado: ANALISIS DE NEGOCIO; NO ES ADR NI ASESORIA LEGAL  
Ultima reconciliacion con el roadmap: 2026-07-29

La decision vinculante se mantiene pendiente en Fase 12 de
`roadmap/roadmap_01.md`. Este documento enumera alternativas y riesgos; no
declara una licencia adoptada.

## El problema real, sin adornos

Con licencia permisiva pura, cualquiera —incluido AWS, Azure o GCP— puede tomar tu código, hostearlo como servicio administrado, cobrar por él, y no deberte ni un dólar ni una línea de crédito. Es exactamente lo que pasó con Redis (de ahí nació SSPL, luego el tri-licenciamiento actual) y con MongoDB, Elasticsearch y Terraform. El patrón se repite tanto que ya tiene nombre: "cloud provider free-riding".

Las opciones reales (no son excluyentes)
1. Licencia con cláusula anti-SaaS (BSL / FSL / Elastic License v2 / SSPL)

En vez de MIT/BSD puro, usas una licencia "source-available" que dice: "puedes leer el código, modificarlo, correrlo tú mismo, incluso en tu empresa — pero no puedes ofrecerlo como servicio administrado en competencia con nosotros sin un acuerdo comercial."

BSL (Business Source License) — la usa MariaDB, CockroachDB, HashiCorp (Terraform/Vault/Consul). Tiene una fecha de conversión automática a licencia abierta (ej. 4 años después), lo que da confianza a la comunidad de que no es un secuestro permanente.
FSL (Functional Source License) — más simple que BSL, misma idea.
Elastic License v2 / SSPL — variantes más agresivas, usadas por Elastic y MongoDB.

Esto es lo que directamente evita que AWS tome tu proyecto y lo venda como "UltraKV administrado" sin pagarte. Tú sigues siendo la única entidad que puede ofrecer legalmente el hosting como servicio, o vender licencias comerciales a quien quiera hacerlo.

Trade-off: pierdes el sello "open source" en sentido estricto (OSI no aprueba estas licencias), lo que puede frenar adopción en empresas que exigen licencias OSI-aprobadas por política interna. Es exactamente la tensión que hoy empuja a algunos hacia Valkey en vez de Redis.

2. Open core (la más usada en 2026 para herramientas de infraestructura)

El motor KV base (lo que ya tienes en Fases 0-3: RAM, Bitcask, TCP) va con licencia permisiva o BSL, gratis. Pero features de valor empresarial quedan cerradas y solo se venden con licencia comercial:

Cluster/sharding/replicación con quorum (tu Fase 7).
SSO, ACLs avanzadas, auditoría de compliance.
Backup automatizado, DR, dashboards de observabilidad gerenciales.
Soporte 24/7 con SLA.

Esto es literalmente el modelo de GitLab, Elastic y Redis Enterprise: el core corre gratis, lo que necesita una empresa grande para producción seria (cluster, seguridad, soporte) se paga.

3. Dual licensing

Licencia abierta (AGPL, por ejemplo) para quien también libera su código bajo la misma licencia, y licencia comercial separada para quien quiere embeberlo en un producto propietario sin esa obligación. Funciona bien quintaesencialmente para motores de base de datos — que es exactamente lo que eres.

4. Control de marca (independiente de la licencia del código)

Aunque el código sea abierto, el nombre "UltraKV" y su marca pueden ser tuyos vía trademark. Esto es lo que hace MongoDB, Docker y otros: cualquiera puede tomar el código y ofrecer un servicio, pero no puede llamarlo "UltraKV" ni "UltraKV Cloud" — tiene que hacer un fork con otro nombre (como pasó con Valkey vs Redis). Esto no impide que AWS te "fork-ee", pero sí les cuesta la marca y la confusión de mercado que da tu nombre.

5. Ser tú quien ofrece el hosting primero

La estrategia más efectiva contra el free-riding no es solo legal, es de mercado: lanza tú el servicio administrado (UltraKV Cloud) antes de que cualquier gate de licencia sea puesto a prueba. Si ya tienes usuarios en tu propia nube gestionada cuando AWS decide ofrecerlo, compites desde una posición de producto, soporte y cercanía al roadmap que un proveedor genérico no puede igualar rápido.

6. Ingresos que no dependen de la licencia en absoluto
Soporte y consultoría (contratos enterprise, SLA).
Certificaciones de compliance (SOC2, HIPAA) que solo tú puedes ofrecer con garantía.
Training y servicios profesionales de migración desde Redis.
Qué te recomendaría concretamente para UltraKV

Dado que tu diferenciador de producto ya es "durabilidad por clave + memory safety verificado" para sectores regulados (banca, salud, gobierno) — un público que típicamente sí paga por soporte y SLA formal, no busca solo código gratis — la combinación más coherente con tu propio roadmap es:

BSL o FSL para el motor core, con conversión automática a licencia abierta en 3-4 años (da confianza a la comunidad sin regalar el negocio hoy).
Open core: cluster (Fase 7), ACLs avanzadas (Fases 5.1/12), y dashboards de observabilidad como capa comercial separada.
Trademark registrado sobre "UltraKV" desde el inicio, barato de hacer y con protección real de marca.
Lanzar tu propio managed service en cuanto Fase 5.1 esté cerrada, no esperar a tener todo el roadmap completo.

Esto reemplaza la recomendacion preliminar de licencia permisiva registrada en
`promt/Roadmap09.md`. La decision final requiere el ADR de Fase 12 y revision
legal antes de publicar o distribuir UltraKV.

Nota importante: esto es estrategia de negocio, no asesoría legal — la redacción exacta de una licencia BSL/FSL con cláusulas de no-competencia necesita un abogado especializado en propiedad intelectual antes de publicarla.

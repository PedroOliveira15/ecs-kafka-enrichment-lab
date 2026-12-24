# Security boundaries

The [local profile](src/main/resources/application-local.properties) uses plaintext Kafka and a fixed HTTP fixture inside an isolated network with no published host ports. The test script generates a temporary database password. The worker runs as a non-root user with a read-only root filesystem.

The [directory client](src/main/kotlin/dev/pedro/network/DeviceDirectory.kt) refuses redirects. It requires an HTTPS origin outside the local fixture, validates device IDs and expects a fixed-length JSON response of up to 4 KiB. The failure topic contains only a replay pointer. Restrict read access to the original topic and retain readings long enough for replay.

[Terraform](infra/worker.tf) is a reviewable configuration with zero tasks. A live environment would require a reviewed AWS account allowlist, private subnets, restricted egress, a digest-pinned ECR image, trusted TLS certificates, Kafka SCRAM credentials, Secrets Manager references and a separately migrated PostgreSQL database. Never commit secrets, state, plans, production readings or logs. Test with mock plans only.

## Monitoring and test data

The local profile enables a read-only `GET /metrics` listener on the private worker network. It exposes bounded labels and aggregates. Prometheus and Grafana run only in the optional monitoring stack. Check mode has no published ports. Explore mode connects only Grafana to a second bridge and publishes its UI on a temporary IPv4 loopback port. The script generates a new admin password and shows it only in interactive mode. Do not share terminal captures with the password. The monitoring services keep their state in memory.

The demo uses Docker on a trusted local machine. Users with access to the Docker engine can inspect container environment variables. The local fixture, plaintext internal traffic and dashboard credentials are unsuitable for shared deployment. For real deployment review access, TLS, retention, network policy and a managed metrics collector first. The saved evidence contains synthetic identifiers and times only.

## Segurança

O perfil local usa uma rede Docker interna, sem portas publicadas. A senha do banco é temporária. HTTP e Kafka sem TLS ficam restritos à demonstração. Fora desse ambiente, a API exige HTTPS e respostas JSON com tamanho declarado de até 4 KiB. O cliente recusa redirecionamentos. O tópico de falha guarda apenas a referência para reprocessamento.

Um ambiente real exige revisão da conta, rede privada com saída restrita, certificados confiáveis, Kafka com SCRAM, segredos gerenciados, imagem fixa por digest e banco com migrações aplicadas. Mantenha credenciais, estado do Terraform, planos, dados reais e logs fora do Git. Para testar, execute apenas os planos simulados.

O perfil local habilita somente `GET /metrics` na rede privada do serviço. O modo `Check` não publica portas. No modo `Explore`, apenas o Grafana recebe uma segunda rede e uma porta temporária em `127.0.0.1`. O script gera uma senha de administrador por execução. Evite compartilhar a tela com essa senha. Quem controla o Docker pode consultar as variáveis dos contêineres. Use apenas uma máquina local de confiança e dados sintéticos.

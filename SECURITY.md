# Security boundaries

The [local profile](src/main/resources/application-local.properties) uses plaintext Kafka and a fixed HTTP fixture inside an isolated network with no published host ports. The test script generates a temporary database password. The worker runs as a non-root user with a read-only root filesystem.

The [directory client](src/main/kotlin/dev/pedro/network/DeviceDirectory.kt) refuses redirects. It requires an HTTPS origin outside the local fixture, validates device IDs and expects a fixed-length JSON response of up to 4 KiB. The failure topic contains only a replay pointer. Restrict read access to the original topic and retain readings long enough for replay.

[Terraform](infra/worker.tf) is a reviewable configuration with zero tasks. A live environment would require a reviewed AWS account allowlist, private subnets, restricted egress, a digest-pinned ECR image, trusted TLS certificates, Kafka SCRAM credentials, Secrets Manager references and a separately migrated PostgreSQL database. Never commit secrets, state, plans, production readings or logs. Test with mock plans only.

## Segurança

O perfil local usa uma rede Docker interna, sem portas publicadas. A senha do banco é temporária. HTTP e Kafka sem TLS ficam restritos à demonstração. Fora desse ambiente, a API exige HTTPS e respostas JSON com tamanho declarado de até 4 KiB. O cliente recusa redirecionamentos. O tópico de falha guarda apenas a referência para reprocessamento.

Um ambiente real exige revisão da conta, rede privada com saída restrita, certificados confiáveis, Kafka com SCRAM, segredos gerenciados, imagem fixa por digest e banco com migrações aplicadas. Mantenha credenciais, estado do Terraform, planos, dados reais e logs fora do Git. Para testar, execute apenas os planos simulados.

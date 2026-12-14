# Testes de tolerância a falhas

Resumo transcrito da Tabela 1 do artigo (página 4). Não é um registro bruto de execução nem uma nova bateria de testes.

| Cenário | Falha injetada | Resultado relatado |
|---|---|---|
| Replicação normal | Nenhuma | Snapshot coerente; senha de teste encontrada em aproximadamente 12 s. |
| Réplica inacessível | Réplica não inicia | Mestre registra UNAVAILABLE e continua; senha encontrada. |
| Queda do mestre com réplica | +10,7 s | Worker 3 eleito; 3255 tarefas herdadas e 3 reenfileiradas; senha encontrada em +27,8 s. |
| Queda do mestre sem réplica | +6,2 s | Recuperação por estimativa local; senha encontrada em +30,5 s. |
| Queda de worker | Worker 2 em +4,4 s | Watchdog reenfileira tarefa, concluída pelo Worker 3. |
| Falhas combinadas | Mestre +6,0 s; Worker 1 +9,3 s | Recuperação de estado; senha encontrada pelo Worker 4 em +37,2 s. |

O artigo relata execução em localhost multiprocesso, Windows, Python 3.12 e grpcio 1.71.0. Os logs e arquivos resultado.json originais não acompanharam os arquivos recebidos.

from producer import montar_evento, publicar, producer

publicar(montar_evento("PedidoCancelado", 1, "ped-cf7a8a90", "app-cliente",
                       {"motivo": "desistencia", "cancelado_por": "cliente"}))
producer.flush()
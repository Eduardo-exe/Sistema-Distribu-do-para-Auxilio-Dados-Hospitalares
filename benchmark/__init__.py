"""
Módulo de Benchmark e Teste de Carga Distribuído para o Sistema Hospitalar.
Suporta:
- Modo 1: Rajada Contínua (Closed-Loop)
- Modo 2: Burst Simultâneo com Barreira de Sincronização (Open-Loop Coordenado)
"""

from .gerador import LoadGenerator, BenchmarkMetrics, ReservoirSampler

__all__ = ["LoadGenerator", "BenchmarkMetrics", "ReservoirSampler"]

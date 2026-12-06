"""Interface abstrata e registro de coletores para Assembleias Legislativas Estaduais.

Define o contrato padrão (BaseStateCollector) para que novas integrações
estaduais (ex: ALMG, ALESP, ALERJ) possam ser plugadas na pipeline mantendo
padronização de modelos, ciclo de vida HTTP e persistência na camada Bronze.
"""

from __future__ import annotations

import argparse
import json
import logging
from abc import ABC, abstractmethod
from datetime import date, timedelta
from pathlib import Path
from typing import Any, ClassVar

import httpx
from pydantic import BaseModel, Field

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
)
logger = logging.getLogger("ingestion.base_estadual")


class AtoEstadualBruto(BaseModel):
    """Contrato padronizado de proposição/ato coletado em Assembleia Estadual."""

    uf: str = Field(..., min_length=2, max_length=2, description="Sigla da UF (ex: MG)")
    codigo_ibge_uf: str = Field(..., description="Código IBGE de 2 dígitos da UF (ex: 31)")
    casa_legislativa: str = Field(..., description="Sigla da casa (ex: ALMG, ALESP)")
    id_origem: str = Field(..., description="Identificador único na fonte estadual")
    tipo_ato: str = Field(..., description="Tipo do ato (ex: PL, PEC, PLC, DEC)")
    numero: str | None = Field(default=None)
    ano: int | None = Field(default=None)
    data_apresentacao: date | None = Field(default=None)
    ementa: str = Field(default="")
    situacao: str | None = Field(default=None)
    url_origem: str | None = Field(default=None)
    payload_bruto: dict[str, Any] = Field(default_factory=dict)


class VotacaoEstadualBruta(BaseModel):
    """Contrato padronizado de votação coletada em Assembleia Estadual."""

    uf: str = Field(..., min_length=2, max_length=2)
    codigo_ibge_uf: str
    casa_legislativa: str
    id_votacao_origem: str
    id_ato_origem: str | None = Field(default=None)
    data_votacao: date | None = Field(default=None)
    descricao: str = Field(default="")
    resultado: str | None = Field(default=None)
    votos_sim: int | None = Field(default=None, ge=0)
    votos_nao: int | None = Field(default=None, ge=0)
    abstencoes: int | None = Field(default=None, ge=0)
    payload_bruto: dict[str, Any] = Field(default_factory=dict)


class ResultadoColetaEstadual(BaseModel):
    """Resumo estruturado de uma execução estadual na camada Bronze."""

    uf: str
    casa_legislativa: str
    atos_coletados: int = Field(..., ge=0)
    votacoes_coletadas: int = Field(..., ge=0)
    caminho_atos: str
    caminho_votacoes: str


class BaseStateCollector(ABC):
    """Classe base abstrata para coletores de Assembleias Legislativas Estaduais."""

    uf: str
    codigo_ibge_uf: str
    casa_legislativa: str

    def __init__(
        self,
        bronze_dir: Path | str = Path("data/bronze/estaduais"),
        timeout: float = 30.0,
    ) -> None:
        if not getattr(self, "uf", None) or not getattr(self, "codigo_ibge_uf", None):
            raise ValueError("Subclasses devem definir os atributos de classe 'uf' e 'codigo_ibge_uf'.")

        self.uf = self.uf.upper()
        self.bronze_dir = Path(bronze_dir) / self.uf.lower()
        self.bronze_dir.mkdir(parents=True, exist_ok=True)

        self._client = httpx.Client(
            timeout=timeout,
            headers={
                "Accept": "application/json",
                "User-Agent": f"monitor-dados-publicos/1.0 ({self.casa_legislativa})",
            },
            follow_redirects=True,
        )

    def __enter__(self) -> BaseStateCollector:
        return self

    def __exit__(self, *args: object) -> None:
        self.close()

    def close(self) -> None:
        self._client.close()

    @abstractmethod
    def coletar_proposicoes(
        self,
        data_inicio: date,
        data_fim: date,
    ) -> list[AtoEstadualBruto]:
        """Coleta proposições/atos legislativos estaduais no intervalo informado."""

    @abstractmethod
    def coletar_votacoes(
        self,
        data_inicio: date,
        data_fim: date,
    ) -> list[VotacaoEstadualBruta]:
        """Coleta votações estaduais no intervalo informado."""

    def executar_coleta(
        self,
        data_inicio: date,
        data_fim: date,
    ) -> ResultadoColetaEstadual:
        """Executa a coleta completa (atos + votações) e persiste os arquivos na Bronze."""
        logger.info(
            "Iniciando coleta estadual | %s (%s) | %s a %s",
            self.casa_legislativa,
            self.uf,
            data_inicio.isoformat(),
            data_fim.isoformat(),
        )

        atos = self.coletar_proposicoes(data_inicio, data_fim)
        votacoes = self.coletar_votacoes(data_inicio, data_fim)

        sufixo = f"{data_inicio.isoformat()}_a_{data_fim.isoformat()}.json"
        path_atos = self.bronze_dir / f"atos_{sufixo}"
        path_votacoes = self.bronze_dir / f"votacoes_{sufixo}"

        path_atos.write_text(
            json.dumps([a.model_dump(mode="json") for a in atos], ensure_ascii=False, indent=2),
            encoding="utf-8",
        )
        path_votacoes.write_text(
            json.dumps([v.model_dump(mode="json") for v in votacoes], ensure_ascii=False, indent=2),
            encoding="utf-8",
        )

        logger.info(
            "Coleta %s concluída | atos=%d | votacoes=%d",
            self.casa_legislativa,
            len(atos),
            len(votacoes),
        )
        return ResultadoColetaEstadual(
            uf=self.uf,
            casa_legislativa=self.casa_legislativa,
            atos_coletados=len(atos),
            votacoes_coletadas=len(votacoes),
            caminho_atos=str(path_atos),
            caminho_votacoes=str(path_votacoes),
        )


class StateCollectorRegistry:
    """Registro central para plugar coletores estaduais por sigla da UF."""

    _collectors: ClassVar[dict[str, type[BaseStateCollector]]] = {}

    @classmethod
    def register(cls, collector_cls: type[BaseStateCollector]) -> type[BaseStateCollector]:
        uf = collector_cls.uf.upper()
        cls._collectors[uf] = collector_cls
        return collector_cls

    @classmethod
    def get(cls, uf: str) -> type[BaseStateCollector]:
        chave = uf.upper()
        if chave not in cls._collectors:
            disponiveis = ", ".join(sorted(cls._collectors)) or "nenhum"
            raise KeyError(f"Coletor estadual para UF '{chave}' não registrado (disponíveis: {disponiveis}).")
        return cls._collectors[chave]

    @classmethod
    def list_ufs(cls) -> list[str]:
        return sorted(cls._collectors.keys())


class _ExemploALMGStubCollector(BaseStateCollector):
    """Implementação de referência (stub) usada apenas no self-test do contrato."""

    uf = "MG"
    codigo_ibge_uf = "31"
    casa_legislativa = "ALMG"

    def coletar_proposicoes(self, data_inicio: date, data_fim: date) -> list[AtoEstadualBruto]:
        return [
            AtoEstadualBruto(
                uf=self.uf,
                codigo_ibge_uf=self.codigo_ibge_uf,
                casa_legislativa=self.casa_legislativa,
                id_origem="ALMG-STUB-001",
                tipo_ato="PL",
                numero="1001",
                ano=data_fim.year,
                data_apresentacao=data_fim,
                ementa="[STUB] Exemplo de proposição estadual para validação do contrato Bronze.",
                situacao="Em tramitação",
                url_origem="https://www.almg.gov.br/",
            )
        ]

    def coletar_votacoes(self, data_inicio: date, data_fim: date) -> list[VotacaoEstadualBruta]:
        return [
            VotacaoEstadualBruta(
                uf=self.uf,
                codigo_ibge_uf=self.codigo_ibge_uf,
                casa_legislativa=self.casa_legislativa,
                id_votacao_origem="ALMG-VOT-STUB-001",
                id_ato_origem="ALMG-STUB-001",
                data_votacao=data_fim,
                descricao="[STUB] Votação em 1º turno no Plenário.",
                resultado="Aprovado",
                votos_sim=48,
                votos_nao=12,
                abstencoes=2,
            )
        ]


def _parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Validação da interface BaseStateCollector")
    parser.add_argument(
        "--self-test",
        action="store_true",
        help="Executa validação do contrato usando um coletor stub de MG (ALMG)",
    )
    return parser.parse_args()


if __name__ == "__main__":
    args = _parse_args()
    if args.self_test:
        StateCollectorRegistry.register(_ExemploALMGStubCollector)
        collector_cls = StateCollectorRegistry.get("MG")
        hoje = date.today()
        with collector_cls() as collector:
            res = collector.executar_coleta(data_inicio=hoje - timedelta(days=7), data_fim=hoje)
            print(json.dumps(res.model_dump(), ensure_ascii=False, indent=2))
    else:
        print(f"Coletores estaduais registrados: {StateCollectorRegistry.list_ufs()}")
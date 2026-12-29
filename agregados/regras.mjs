// Regras comerciais validadas do CS MIX (validação de 23/12/2026 contra os
// valores de referência de Jairon). Este módulo é a fonte única das regras:
// o gerador de agregados e os testes usam exatamente estas funções.
//
// Privacidade: nenhuma função aqui devolve nome, documento ou ID de cliente.
// O ClienteID só é usado, com hash, para a regra de cliente novo.

import { createHash } from "node:crypto";

/** Normaliza nome para comparação: maiúsculas, sem acento, espaços únicos. */
export function normalizarNome(valor) {
  return String(valor ?? "")
    .normalize("NFD")
    .replace(/[̀-ͯ]/g, "")
    .toUpperCase()
    .replace(/\s+/g, " ")
    .trim();
}

/** Os seis clientes de Franquias B2B (nomes normalizados). */
export const CLIENTES_B2B = new Set([
  "CS MIX PEDREIRAS",
  "CSM ALTAMIRA",
  "CSM CODO",
  "CSM TRIZIDELA",
  "CSM TUNTUM",
  "EMPORIO MIX",
]);

/**
 * Equivalências de vendedor -> carteira (BDC). Chaves normalizadas.
 * Venda EXT BDC é tratado à parte porque se divide em duas carteiras.
 */
export const EQUIVALENCIAS_VENDEDOR = {
  "VENDA EXT PK": "venda-pk-jadiel",
  VENDAPK: "venda-pk-jadiel",
  "VENDA PK JADIEL": "venda-pk-jadiel",
  RAVANELE: "ravaneli",
  RAVANELI: "ravaneli",
  "VENDA EXTERNA RAVANELI": "ravaneli",
  "VENDA EXTERNA - RAVANELE": "ravaneli",
  "VENDA EXTERNA RAVANELE": "ravaneli",
  "CAXIAS VENDA EXT": "caxias-venda-ext",
  THOMAZ: "thomaz",
  "BDC DELIVERY": "bdc-delivery",
  "VENDA GRAJAU": "venda-grajau",
};

/** Nomes de exibição das carteiras conhecidas. */
export const NOMES_CARTEIRAS = {
  "franquias-b2b": "Franquias B2B",
  "varejo-bdc": "Varejo BDC",
  ravaneli: "Venda Externa — Ravaneli",
  "venda-pk-jadiel": "Venda PK Jadiel",
  "caxias-venda-ext": "Caxias Venda EXT",
  "bdc-delivery": "BDC Delivery",
  thomaz: "Thomaz",
  "venda-grajau": "Venda Grajaú",
};

/**
 * Equivalências de vendedor -> PDV. O vendedor do Empório Mix na base é um
 * e-mail pessoal; ele NÃO fica no código. Preencha `pdvPorVendedor` no
 * arquivo de configuração privado do gerador (ver config.exemplo.json).
 * TRIZIDELA JC é propositalmente ausente: é distinto do PDV Trizidela 2.
 */
export const PDV_POR_VENDEDOR_PADRAO = {
  "ALTAMIRA PDV": "altamira-pdv",
  "CSM ALTAMIRA": "altamira-pdv",
  "PDV TRIZIDELA 2": "pdv-trizidela-2",
  "CSM TRIZIDELA": "pdv-trizidela-2",
  "CSM EMPORIO MIX": "emporio-mix",
  "EMPORIO MIX PDV": "emporio-mix",
  "CSM ITZ": "pdv-itz",
  "PDV ITZ": "pdv-itz",
};

export const NOMES_PDVS = {
  "altamira-pdv": "Altamira PDV",
  "emporio-mix": "Empório Mix",
  "pdv-trizidela-2": "PDV Trizidela 2",
  "pdv-itz": "PDV ITZ",
};

const VENDA_EXT_BDC = new Set(["VENDA EXT BDC", "VENDA EXTERNA BDC"]);

/** Slug estável a partir de um nome normalizado (vendedores fora do mapa). */
export function slugificar(nomeNormalizado) {
  return nomeNormalizado
    .toLowerCase()
    .replace(/[^a-z0-9]+/g, "-")
    .replace(/^-+|-+$/g, "") || "sem-vendedor";
}

/**
 * Classifica uma venda faturada.
 * Retorna { tipo: "pdv", id } ou { tipo: "carteira", id }.
 * `config.pdvPorVendedor` (chaves normalizadas) complementa o padrão.
 */
export function classificarVenda({ vendedor, cliente }, config = {}) {
  const vendedorNorm = normalizarNome(vendedor);
  const pdvPorVendedor = { ...PDV_POR_VENDEDOR_PADRAO, ...(config.pdvPorVendedor ?? {}) };

  if (pdvPorVendedor[vendedorNorm]) {
    return { tipo: "pdv", id: pdvPorVendedor[vendedorNorm] };
  }
  if (VENDA_EXT_BDC.has(vendedorNorm)) {
    const clienteNorm = normalizarNome(cliente);
    return {
      tipo: "carteira",
      id: CLIENTES_B2B.has(clienteNorm) ? "franquias-b2b" : "varejo-bdc",
    };
  }
  if (EQUIVALENCIAS_VENDEDOR[vendedorNorm]) {
    return { tipo: "carteira", id: EQUIVALENCIAS_VENDEDOR[vendedorNorm] };
  }
  // Vendedor fora do mapa continua aparecendo, sem meta cadastrada.
  // Vendedor em branco vira carteira própria, nunca some do total.
  return { tipo: "carteira", id: slugificar(vendedorNorm || "SEM VENDEDOR") };
}

/** Só Pedido Faturado entra nos indicadores. */
export function ehFaturado(statusSistema) {
  return normalizarNome(statusSistema) === "PEDIDO FATURADO";
}

/**
 * Converte ValorFinal para centavos inteiros (evita erro de ponto flutuante).
 * Aceita "1.234,56", "1234,56", "1234.56" e número.
 */
export function valorParaCentavos(valor) {
  if (typeof valor === "number") return Math.round(valor * 100);
  let texto = String(valor ?? "").trim().replace(/[R$\s]/g, "");
  if (!texto) return 0;
  const negativo = texto.startsWith("-");
  texto = texto.replace(/^-/, "");
  if (texto.includes(",")) {
    texto = texto.replace(/\./g, "").replace(",", ".");
  }
  const numero = Number(texto);
  if (!Number.isFinite(numero)) return 0;
  return (negativo ? -1 : 1) * Math.round(numero * 100);
}

export function centavosParaReais(centavos) {
  return Math.round(centavos) / 100;
}

/**
 * Converte DataFaturamento para "AAAA-MM-DD".
 * Aceita "23/12/2026", "23/12/2026 14:05:00" e "2026-12-23[...]".
 * Retorna null quando não reconhece.
 */
export function dataParaISO(valor) {
  const texto = String(valor ?? "").trim();
  let m = texto.match(/^(\d{4})-(\d{2})-(\d{2})/);
  if (m) return `${m[1]}-${m[2]}-${m[3]}`;
  m = texto.match(/^(\d{2})\/(\d{2})\/(\d{4})/);
  if (m) return `${m[3]}-${m[2]}-${m[1]}`;
  return null;
}

/** Hash irreversível do ClienteID para a regra de cliente novo. */
export function hashCliente(clienteId, salt = "") {
  return createHash("sha256").update(`${salt}:${String(clienteId ?? "").trim()}`).digest("hex");
}

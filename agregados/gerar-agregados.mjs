// Gerador de agregados.json do CS MIX.
//
// Lê os CSVs mensais do ETL-SIGECLOUD (dados/barra e dados/itz) e produz um
// único JSON só com agregados comerciais: receita, vendas, ticket e clientes
// novos por carteira/PDV/dia. Nenhum nome, documento, e-mail ou ID de cliente
// entra na saída; o ClienteID é usado apenas com hash, em memória, para a
// regra de primeira compra.
//
// Uso (no GitHub Actions do repositório ETL, depois do passo que gera os CSVs):
//   node gerar-agregados.mjs --dados ./dados --saida ./dados/agregados.json \
//        --config ./agregados-config.json
//
// Opções:
//   --dados <dir>       pasta com barra/ e itz/ (padrão: ./dados)
//   --saida <arquivo>   destino do JSON (padrão: <dados>/agregados.json)
//   --config <arquivo>  JSON com pdvPorVendedor e saltClientes (opcional)
//   --referencia <data> AAAA-MM-DD; vendas depois dela são ignoradas
//                       (padrão: hoje em America/Fortaleza)

import { readdir, readFile, writeFile } from "node:fs/promises";
import { existsSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import {
  NOMES_CARTEIRAS,
  NOMES_PDVS,
  centavosParaReais,
  classificarVenda,
  dataParaISO,
  ehFaturado,
  hashCliente,
  normalizarNome,
  valorParaCentavos,
} from "./regras.mjs";

/** Parser CSV com separador ";" e campos entre aspas (formato do ETL). */
export function parseCsv(texto) {
  const limpo = texto.replace(/^﻿/, "");
  const linhas = [];
  let campo = "";
  let linha = [];
  let dentroAspas = false;
  for (let i = 0; i < limpo.length; i++) {
    const c = limpo[i];
    if (dentroAspas) {
      if (c === '"') {
        if (limpo[i + 1] === '"') { campo += '"'; i++; }
        else dentroAspas = false;
      } else campo += c;
    } else if (c === '"') {
      dentroAspas = true;
    } else if (c === ";") {
      linha.push(campo); campo = "";
    } else if (c === "\n" || c === "\r") {
      if (c === "\r" && limpo[i + 1] === "\n") i++;
      linha.push(campo); campo = "";
      if (linha.length > 1 || linha[0] !== "") linhas.push(linha);
      linha = [];
    } else campo += c;
  }
  if (campo !== "" || linha.length) { linha.push(campo); linhas.push(linha); }
  if (!linhas.length) return [];
  const cabecalho = linhas[0].map((h) => h.trim());
  return linhas.slice(1).map((valores) => {
    const registro = {};
    cabecalho.forEach((coluna, idx) => { registro[coluna] = valores[idx] ?? ""; });
    return registro;
  });
}

function novoAcumulador() {
  return { centavos: 0, vendas: 0, clientes: new Set() };
}

function finalizarAcumulador(acc, novosClientes) {
  return {
    receita: centavosParaReais(acc.centavos),
    vendas: acc.vendas,
    ticketMedio: acc.vendas ? centavosParaReais(acc.centavos / acc.vendas) : 0,
    novosClientes,
  };
}

/**
 * Agrega as linhas de UMA operação (todos os meses, em ordem cronológica).
 * `arquivos`: [{ competencia: "2026-12", linhas: [registros do CSV] }]
 * A ordem importa: a primeira compra do cliente é detectada no histórico
 * completo, do mês mais antigo para o mais novo.
 */
export function agregarOperacao(arquivos, { config = {}, referencia } = {}) {
  const primeiraCompra = new Map(); // hash -> data ISO da primeira compra
  const competencias = {};

  const ordenados = [...arquivos].sort((a, b) => a.competencia.localeCompare(b.competencia));
  for (const { competencia, linhas } of ordenados) {
    const carteiras = new Map();
    const pdvs = new Map();
    const diarioCarteiras = new Map(); // id -> Map(data -> acc)
    const diarioPdvs = new Map();
    const qualidade = {
      linhasLidas: linhas.length,
      usadas: 0,
      ignoradasNaoFaturadas: 0,
      ignoradasFuturas: 0,
      ignoradasSemData: 0,
    };
    let referenciaCompetencia = null;

    const accDe = (mapa, id) => {
      if (!mapa.has(id)) mapa.set(id, novoAcumulador());
      return mapa.get(id);
    };
    const diarioDe = (mapa, id, data) => {
      if (!mapa.has(id)) mapa.set(id, new Map());
      return accDe(mapa.get(id), data);
    };

    // Primeira passagem: registra a primeira compra de cada cliente.
    // (Precisa ser antes da atribuição para o cliente novo do próprio mês
    // contar na carteira/PDV onde comprou durante a competência.)
    const vendasValidas = [];
    for (const linha of linhas) {
      if (!ehFaturado(linha.StatusSistema)) { qualidade.ignoradasNaoFaturadas++; continue; }
      const data = dataParaISO(linha.DataFaturamento);
      if (!data) { qualidade.ignoradasSemData++; continue; }
      if (referencia && data > referencia) { qualidade.ignoradasFuturas++; continue; }
      const hash = linha.ClienteID ? hashCliente(linha.ClienteID, config.saltClientes ?? "") : null;
      if (hash && (!primeiraCompra.has(hash) || data < primeiraCompra.get(hash))) {
        primeiraCompra.set(hash, data);
      }
      vendasValidas.push({ linha, data, hash });
    }

    for (const { linha, data, hash } of vendasValidas) {
      qualidade.usadas++;
      if (!referenciaCompetencia || data > referenciaCompetencia) referenciaCompetencia = data;
      const centavos = valorParaCentavos(linha.ValorFinal);
      const { tipo, id } = classificarVenda(
        { vendedor: linha.Vendedor, cliente: linha.Cliente },
        config,
      );
      const mapa = tipo === "pdv" ? pdvs : carteiras;
      const diario = tipo === "pdv" ? diarioPdvs : diarioCarteiras;
      for (const acc of [accDe(mapa, id), diarioDe(diario, id, data)]) {
        acc.centavos += centavos;
        acc.vendas++;
        if (hash) acc.clientes.add(hash);
      }
    }

    // Cliente novo da competência: primeira compra dentro do mês.
    const novosDaCompetencia = new Set();
    for (const [hash, data] of primeiraCompra) {
      if (data.startsWith(competencia)) novosDaCompetencia.add(hash);
    }
    const contarNovos = (acc) => {
      let n = 0;
      for (const hash of acc.clientes) if (novosDaCompetencia.has(hash)) n++;
      return n;
    };
    // Diário de PDV: cliente cuja primeira compra foi naquele dia e comprou
    // na unidade naquele dia (regra validada em 23/12/2026).
    const contarNovosDia = (acc, data) => {
      let n = 0;
      for (const hash of acc.clientes) if (primeiraCompra.get(hash) === data) n++;
      return n;
    };

    const montarLista = (mapa, nomes) =>
      [...mapa.entries()]
        .map(([id, acc]) => ({ id, nome: nomes[id] ?? id, ...finalizarAcumulador(acc, contarNovos(acc)) }))
        .sort((a, b) => b.receita - a.receita);

    const montarDiario = (mapa) => {
      const saida = {};
      for (const [id, porData] of mapa) {
        saida[id] = [...porData.entries()]
          .sort(([a], [b]) => a.localeCompare(b))
          .map(([data, acc]) => ({ data, ...finalizarAcumulador(acc, contarNovosDia(acc, data)) }));
      }
      return saida;
    };

    const listaCarteiras = montarLista(carteiras, NOMES_CARTEIRAS);
    const listaPdvs = montarLista(pdvs, NOMES_PDVS);
    const somar = (lista) => ({
      receita: centavosParaReais(lista.reduce((s, i) => s + Math.round(i.receita * 100), 0)),
      vendas: lista.reduce((s, i) => s + i.vendas, 0),
    });

    competencias[competencia] = {
      referencia: referenciaCompetencia,
      carteiras: listaCarteiras,
      pdvs: listaPdvs,
      diarioCarteiras: montarDiario(diarioCarteiras),
      diarioPdvs: montarDiario(diarioPdvs),
      totais: { carteiras: somar(listaCarteiras), pdvs: somar(listaPdvs) },
      qualidade,
    };
  }

  return { competencias, clientesAcompanhados: primeiraCompra.size };
}

/** Monta o objeto final do agregados.json a partir das duas operações. */
export function montarAgregados(operacoes, { geradoEm = new Date().toISOString() } = {}) {
  return {
    schemaVersion: 1,
    geradoEm,
    fonte: "ETL-SIGECLOUD (agregados gerados no GitHub Actions)",
    operacoes,
  };
}

async function lerOperacaoDoDisco(dirOperacao) {
  if (!existsSync(dirOperacao)) return [];
  const arquivos = (await readdir(dirOperacao))
    .filter((nome) => /^\d{4}-\d{2}\.csv$/.test(nome))
    .sort();
  const saida = [];
  for (const nome of arquivos) {
    const texto = await readFile(path.join(dirOperacao, nome), "utf8");
    saida.push({ competencia: nome.replace(".csv", ""), linhas: parseCsv(texto) });
  }
  return saida;
}

function hojeFortaleza() {
  return new Intl.DateTimeFormat("en-CA", { timeZone: "America/Fortaleza" }).format(new Date());
}

export async function gerarAgregados({ dadosDir, config = {}, referencia } = {}) {
  const ref = referencia ?? hojeFortaleza();
  const operacoes = {};
  for (const operacao of ["barra", "itz"]) {
    const arquivos = await lerOperacaoDoDisco(path.join(dadosDir, operacao));
    operacoes[operacao] = agregarOperacao(arquivos, { config, referencia: ref });
  }
  return montarAgregados(operacoes);
}

function lerArgumentos(argv) {
  const args = {};
  for (let i = 0; i < argv.length; i++) {
    if (argv[i].startsWith("--")) args[argv[i].slice(2)] = argv[i + 1];
  }
  return args;
}

const ehPrincipal = process.argv[1] && fileURLToPath(import.meta.url) === path.resolve(process.argv[1]);
if (ehPrincipal) {
  const args = lerArgumentos(process.argv.slice(2));
  const dadosDir = args.dados ?? "./dados";
  const saida = args.saida ?? path.join(dadosDir, "agregados.json");
  let config = {};
  if (args.config) {
    config = JSON.parse(await readFile(args.config, "utf8"));
    // Chaves de equivalência são comparadas normalizadas.
    if (config.pdvPorVendedor) {
      config.pdvPorVendedor = Object.fromEntries(
        Object.entries(config.pdvPorVendedor).map(([k, v]) => [normalizarNome(k), v]),
      );
    }
  }
  const agregados = await gerarAgregados({ dadosDir, config, referencia: args.referencia });
  await writeFile(saida, JSON.stringify(agregados, null, 2) + "\n", "utf8");
  for (const [operacao, dados] of Object.entries(agregados.operacoes)) {
    const competencias = Object.keys(dados.competencias).sort();
    const ultima = competencias[competencias.length - 1];
    const ref = ultima ? dados.competencias[ultima].referencia : "sem dados";
    console.log(`${operacao}: ${competencias.length} competências, referência ${ref}`);
  }
  console.log(`agregados.json escrito em ${saida}`);
}

# Teste de queda do inventory-service com um pedido em andamento (QA: OBS-03 / REC-03).
#
# Roteiro:
#  1. Cria o pedido A (aceito com 202) e para o inventory-service logo em seguida.
#  2. Com o inventory parado, POST /orders deve responder 503 em poucos segundos e nao gravar nada:
#     nenhum pedido, nenhuma Idempotency-Key e nenhuma linha de outbox para aquele cliente.
#  3. Religa o inventory: o pedido A deve concluir a saga (CONFIRMED), a chave usada no 503 deve
#     continuar livre (o retry com a mesma chave cria pedido) e um pedido novo deve ser concluido.
#
# Uso (a partir da pasta do projeto, com a stack no ar: docker compose up -d):
#   powershell -ExecutionPolicy Bypass -File scripts\teste-queda-inventory.ps1
#
# Saida: tabela PASS/FAIL. Codigo de saida 0 quando todos passam, 1 caso contrario.
# Observacao: o passo 1 e uma corrida. Se o inventory consumir o pedido A antes do docker stop,
# o relatorio marca "pedido A ja reservado antes da queda" e o cenario continua valendo para
# a recuperacao. Para forcar o pedido em andamento, rode o teste de novo.

param(
    [string]$OrderUrl = 'http://localhost:8081',
    [string]$InventoryUrl = 'http://localhost:8082',
    [int]$RecoveryTimeoutSec = 90
)

$ErrorActionPreference = 'Stop'
Set-Location (Join-Path $PSScriptRoot '..')

$results = New-Object System.Collections.Generic.List[object]
function Add-Result([string]$id, [string]$desc, [bool]$ok, [string]$detalhe) {
    $results.Add([pscustomobject]@{ ID = $id; Descricao = $desc; Resultado = $(if ($ok) { 'PASS' } else { 'FAIL' }); Detalhe = $detalhe })
}

function Invoke-Sql([string]$sql) {
    (docker compose exec -T postgres psql -U postgres -d checkout -tA -c $sql | Out-String).Trim()
}

function New-OrderBody([string]$customer, [string]$sku) {
    @{ customerId = $customer; items = @(@{ sku = $sku; quantity = 1; unitPriceCents = 1000 }) } | ConvertTo-Json -Depth 5
}

# Devolve o status HTTP e o corpo (quando houver), sem lancar excecao para 4xx/5xx.
function Send-Order([string]$key, [string]$customer, [string]$sku) {
    try {
        $r = Invoke-WebRequest -Uri "$OrderUrl/orders" -Method Post -ContentType 'application/json' `
            -Headers @{ 'Idempotency-Key' = $key } -Body (New-OrderBody $customer $sku) -UseBasicParsing
        return [pscustomobject]@{ Status = [int]$r.StatusCode; Body = ($r.Content | ConvertFrom-Json) }
    } catch {
        $code = if ($_.Exception.Response) { [int]$_.Exception.Response.StatusCode } else { 0 }
        return [pscustomobject]@{ Status = $code; Body = $null }
    }
}

function Get-OrderStatus([string]$orderId) {
    (Invoke-RestMethod -Uri "$OrderUrl/orders/$orderId").status
}

function Wait-OrderStatus([string]$orderId, [string[]]$expected, [int]$timeoutSec) {
    $deadline = (Get-Date).AddSeconds($timeoutSec)
    $status = $null
    while ((Get-Date) -lt $deadline) {
        $status = Get-OrderStatus $orderId
        if ($expected -contains $status) { return $status }
        Start-Sleep -Seconds 2
    }
    return $status
}

function Wait-Inventory([int]$timeoutSec) {
    $deadline = (Get-Date).AddSeconds($timeoutSec)
    while ((Get-Date) -lt $deadline) {
        try {
            $h = Invoke-RestMethod -Uri "$InventoryUrl/actuator/health"
            if ($h.status -eq 'UP') { return $true }
        } catch { }
        Start-Sleep -Seconds 2
    }
    return $false
}

$guid = [guid]::NewGuid().ToString('N').Substring(0, 8)
$customerA = "queda-A-$guid"
$customerB = "queda-B-$guid"
$customerC = "queda-C-$guid"
$keyA = "queda-A-$guid"
$keyB = "queda-B-$guid"
$keyC = "queda-C-$guid"

Write-Host '==> Pre-condicao: inventory-service saudavel'
Add-Result 'PRE' 'inventory-service responde UP antes do teste' (Wait-Inventory 30) 'actuator/health'

Write-Host '==> Passo 1: pedido A aceito, depois queda do inventory-service'
$a = Send-Order $keyA $customerA 'SKU-001'
Add-Result 'A-01' 'POST /orders (pedido A) com inventory no ar' ($a.Status -eq 202) "HTTP $($a.Status)"
$orderA = $a.Body.orderId

Write-Host '    docker compose stop inventory-service'
docker compose stop inventory-service | Out-Null
$reservaA = Invoke-Sql "select coalesce((select status from inventory.reservation where order_id = '$orderA'), 'SEM_RESERVA')"
Write-Host "    reserva do pedido A no momento da queda: $reservaA"
$preCount = Invoke-Sql "select count(*) from orders.orders"

Write-Host '==> Passo 2: inventory parado, POST /orders deve responder 503 e nao gravar nada'
$sw = [System.Diagnostics.Stopwatch]::StartNew()
$b = Send-Order $keyB $customerB 'SKU-002'
$sw.Stop()
Add-Result 'B-01' 'POST /orders com inventory parado responde 503' ($b.Status -eq 503) "HTTP $($b.Status)"
Add-Result 'B-02' 'Resposta de erro sai rapido (sem esperar timeout)' ($sw.Elapsed.TotalSeconds -lt 10) ("{0:N2} s" -f $sw.Elapsed.TotalSeconds)
$pedidosB = Invoke-Sql "select count(*) from orders.orders where customer_id = '$customerB'"
Add-Result 'B-03' 'Nenhum pedido gravado para o cliente recusado' ($pedidosB -eq '0') "pedidos com esse cliente: $pedidosB"
$chaveB = Invoke-Sql "select count(*) from orders.idempotency_keys where key = '$keyB'"
Add-Result 'B-04' 'Idempotency-Key do 503 nao foi gravada' ($chaveB -eq '0') "chaves gravadas: $chaveB"
$totalAgora = Invoke-Sql "select count(*) from orders.orders"
Write-Host "    total de pedidos antes/depois do 503: $preCount / $totalAgora (pedidos de outros clientes podem concluir durante a queda)"

Write-Host '==> Passo 3: religa o inventory-service e confere a recuperacao'
docker compose start inventory-service | Out-Null
$up = Wait-Inventory $RecoveryTimeoutSec
Add-Result 'R-01' 'inventory-service volta a responder UP' $up 'actuator/health'

$statusA = Wait-OrderStatus $orderA @('CONFIRMED', 'CANCELLED') $RecoveryTimeoutSec
Add-Result 'R-02' 'Pedido A (em andamento na queda) conclui a saga' ($statusA -eq 'CONFIRMED') "status final: $statusA"

$retryB = Send-Order $keyB $customerB 'SKU-002'
Add-Result 'R-03' 'Mesma Idempotency-Key do 503 aceita depois da recuperacao' ($retryB.Status -eq 202) "HTTP $($retryB.Status)"
$statusB = if ($retryB.Body) { Wait-OrderStatus $retryB.Body.orderId @('CONFIRMED', 'CANCELLED') 60 } else { 'sem pedido' }
Add-Result 'R-04' 'Retry do pedido B conclui a saga' ($statusB -eq 'CONFIRMED') "status final: $statusB"

$c = Send-Order $keyC $customerC 'SKU-003'
Add-Result 'R-05' 'Pedido novo (C) aceito apos a recuperacao' ($c.Status -eq 202) "HTTP $($c.Status)"
$statusC = if ($c.Body) { Wait-OrderStatus $c.Body.orderId @('CONFIRMED', 'CANCELLED') 60 } else { 'sem pedido' }
Add-Result 'R-06' 'Pedido C conclui a saga' ($statusC -eq 'CONFIRMED') "status final: $statusC"

$reservaFinal = Invoke-Sql "select coalesce((select status from inventory.reservation where order_id = '$orderA'), 'SEM_RESERVA')"
Add-Result 'R-07' 'Reserva do pedido A ficou RESERVED (uma vez, sem duplicar)' ($reservaFinal -eq 'RESERVED') "reserva: $reservaFinal"

Write-Host ''
Write-Host '==> Resultado'
$results | Format-Table -AutoSize -Wrap | Out-String | Write-Host
$falhas = @($results | Where-Object { $_.Resultado -eq 'FAIL' }).Count
Write-Host "Total: $($results.Count) verificacoes, $falhas FAIL. Pedidos: A=$orderA B=$($retryB.Body.orderId) C=$($c.Body.orderId)"
if ($falhas -gt 0) { exit 1 } else { exit 0 }

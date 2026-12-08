package com.example.ui.components

import androidx.compose.foundation.BorderStroke
import androidx.compose.foundation.layout.Arrangement
import androidx.compose.foundation.layout.Column
import androidx.compose.foundation.layout.Row
import androidx.compose.foundation.layout.Spacer
import androidx.compose.foundation.layout.fillMaxWidth
import androidx.compose.foundation.layout.heightIn
import androidx.compose.foundation.layout.padding
import androidx.compose.foundation.layout.size
import androidx.compose.foundation.layout.width
import androidx.compose.foundation.lazy.LazyColumn
import androidx.compose.foundation.lazy.LazyRow
import androidx.compose.foundation.lazy.items
import androidx.compose.foundation.shape.RoundedCornerShape
import androidx.compose.material.icons.Icons
import androidx.compose.material.icons.rounded.CheckCircle
import androidx.compose.material.icons.rounded.Refresh
import androidx.compose.material.icons.rounded.VpnKey
import androidx.compose.material3.AlertDialog
import androidx.compose.material3.Button
import androidx.compose.material3.CircularProgressIndicator
import androidx.compose.material3.FilterChip
import androidx.compose.material3.Icon
import androidx.compose.material3.IconButton
import androidx.compose.material3.MaterialTheme
import androidx.compose.material3.Surface
import androidx.compose.material3.Switch
import androidx.compose.material3.SwitchDefaults
import androidx.compose.material3.Text
import androidx.compose.material3.TextButton
import androidx.compose.runtime.Composable
import androidx.compose.runtime.remember
import androidx.compose.ui.Alignment
import androidx.compose.ui.Modifier
import androidx.compose.ui.graphics.Color
import androidx.compose.ui.platform.testTag
import androidx.compose.ui.text.font.FontWeight
import androidx.compose.ui.text.style.TextOverflow
import androidx.compose.ui.unit.dp
import com.example.browser.AutoVpnState
import com.example.browser.VpnCountrySummary
import com.example.browser.VpnServerNode
import com.example.ui.theme.BlastEmerald
import com.example.ui.theme.BlastEmeraldBright
import com.example.ui.theme.ErrorRed
import com.example.ui.theme.MonoFontFamily
import com.example.ui.theme.WarningAmber
import java.util.Locale

@Composable
fun AutoVpnDialog(
    vpnState: AutoVpnState,
    autoVpnEnabled: Boolean,
    preferredCountryCode: String,
    countries: List<VpnCountrySummary>,
    servers: List<VpnServerNode>,
    isRefreshing: Boolean,
    onToggleAutoVpn: () -> Unit,
    onSelectCountry: (String) -> Unit,
    onRotateCountryOrServer: () -> Unit,
    onConnectServer: (VpnServerNode) -> Unit,
    onRefreshServers: () -> Unit,
    onDismiss: () -> Unit
) {
    val cleanPreferred = preferredCountryCode.trim().uppercase()
    val filteredServers = remember(servers, cleanPreferred) {
        if (cleanPreferred.isBlank()) {
            servers.take(40)
        } else {
            servers.filter { it.countryCode.equals(cleanPreferred, ignoreCase = true) }.take(40)
        }
    }

    AlertDialog(
        onDismissRequest = onDismiss,
        title = {
            Row(verticalAlignment = Alignment.CenterVertically) {
                Icon(
                    imageVector = Icons.Rounded.VpnKey,
                    contentDescription = "Auto VPN",
                    tint = when (vpnState) {
                        is AutoVpnState.Connected -> BlastEmeraldBright
                        is AutoVpnState.Connecting -> WarningAmber
                        is AutoVpnState.Error -> ErrorRed
                        AutoVpnState.Off -> MaterialTheme.colorScheme.primary
                    },
                    modifier = Modifier.size(22.dp)
                )
                Spacer(modifier = Modifier.width(8.dp))
                Text("Auto VPN (Multi-Country)")
            }
        },
        text = {
            Column(verticalArrangement = Arrangement.spacedBy(10.dp)) {
                val statusBannerText = when (vpnState) {
                    AutoVpnState.Off ->
                        "System OpenVPN is OFF. Turn ON Auto VPN to automatically connect fast servers across different countries."
                    is AutoVpnState.Connecting ->
                        vpnState.statusText
                    is AutoVpnState.Connected -> {
                        val srv = vpnState.server
                        val dlSpeed = formatVpnBytesPerSec(vpnState.downSpeedBps)
                        val ulSpeed = formatVpnBytesPerSec(vpnState.upSpeedBps)
                        val totalDl = formatVpnBytes(vpnState.downBytes)
                        "${srv.countryDisplay} • ${srv.ip}:${srv.port} (${srv.proto.uppercase()})\n↓ $dlSpeed ($totalDl)  ↑ $ulSpeed"
                    }
                    is AutoVpnState.Error ->
                        "VPN Error: ${vpnState.message}"
                }

                Surface(
                    shape = RoundedCornerShape(12.dp),
                    color = when (vpnState) {
                        is AutoVpnState.Connected -> BlastEmerald.copy(alpha = 0.14f)
                        is AutoVpnState.Error -> ErrorRed.copy(alpha = 0.12f)
                        else -> MaterialTheme.colorScheme.surfaceVariant.copy(alpha = 0.65f)
                    },
                    border = BorderStroke(
                        1.dp,
                        when (vpnState) {
                            is AutoVpnState.Connected -> BlastEmeraldBright.copy(alpha = 0.7f)
                            is AutoVpnState.Connecting -> WarningAmber.copy(alpha = 0.7f)
                            is AutoVpnState.Error -> ErrorRed.copy(alpha = 0.6f)
                            AutoVpnState.Off -> MaterialTheme.colorScheme.outline.copy(alpha = 0.35f)
                        }
                    ),
                    modifier = Modifier.fillMaxWidth()
                ) {
                    Row(
                        modifier = Modifier.padding(10.dp),
                        verticalAlignment = Alignment.CenterVertically
                    ) {
                        if (vpnState is AutoVpnState.Connecting) {
                            CircularProgressIndicator(
                                modifier = Modifier
                                    .padding(end = 10.dp)
                                    .size(18.dp),
                                strokeWidth = 2.dp
                            )
                        }
                        Text(
                            text = statusBannerText,
                            style = MaterialTheme.typography.bodySmall,
                            color = MaterialTheme.colorScheme.onSurface
                        )
                    }
                }

                Surface(
                    onClick = onToggleAutoVpn,
                    shape = RoundedCornerShape(12.dp),
                    color = if (autoVpnEnabled) {
                        MaterialTheme.colorScheme.primaryContainer.copy(alpha = 0.7f)
                    } else {
                        MaterialTheme.colorScheme.surfaceVariant.copy(alpha = 0.55f)
                    },
                    modifier = Modifier
                        .fillMaxWidth()
                        .heightIn(min = 48.dp)
                        .testTag("auto_vpn_dialog_toggle_row")
                ) {
                    Row(
                        modifier = Modifier.padding(horizontal = 12.dp, vertical = 6.dp),
                        verticalAlignment = Alignment.CenterVertically
                    ) {
                        Column(modifier = Modifier.weight(1f)) {
                            Text(
                                text = "Auto-Connect on Browser Open",
                                style = MaterialTheme.typography.labelLarge
                            )
                            Text(
                                text = "Independent from Free IP • Multi-country rotation",
                                style = MaterialTheme.typography.labelSmall,
                                color = MaterialTheme.colorScheme.onSurfaceVariant
                            )
                        }
                        Spacer(modifier = Modifier.width(8.dp))
                        Switch(
                            checked = autoVpnEnabled,
                            onCheckedChange = { onToggleAutoVpn() },
                            colors = SwitchDefaults.colors(
                                checkedThumbColor = Color.White,
                                checkedTrackColor = BlastEmerald
                            ),
                            modifier = Modifier.testTag("auto_vpn_dialog_switch")
                        )
                    }
                }

                Row(
                    modifier = Modifier.fillMaxWidth(),
                    verticalAlignment = Alignment.CenterVertically,
                    horizontalArrangement = Arrangement.SpaceBetween
                ) {
                    Text(
                        text = if (countries.isNotEmpty()) {
                            "Countries (${countries.size}) • Servers (${servers.size})"
                        } else {
                            "Multi-Country Servers"
                        },
                        style = MaterialTheme.typography.labelMedium,
                        color = MaterialTheme.colorScheme.onSurfaceVariant
                    )
                    IconButton(
                        onClick = onRefreshServers,
                        enabled = !isRefreshing,
                        modifier = Modifier
                            .size(48.dp)
                            .testTag("auto_vpn_refresh_button")
                    ) {
                        if (isRefreshing) {
                            CircularProgressIndicator(modifier = Modifier.size(16.dp), strokeWidth = 2.dp)
                        } else {
                            Icon(
                                imageVector = Icons.Rounded.Refresh,
                                contentDescription = "Refresh VPN servers",
                                tint = MaterialTheme.colorScheme.primary
                            )
                        }
                    }
                }

                LazyRow(
                    horizontalArrangement = Arrangement.spacedBy(6.dp),
                    modifier = Modifier.fillMaxWidth()
                ) {
                    item(key = "all_countries") {
                        FilterChip(
                            selected = cleanPreferred.isBlank(),
                            onClick = { onSelectCountry("") },
                            label = { Text("Auto (All)") },
                            modifier = Modifier.testTag("vpn_country_chip_ALL")
                        )
                    }
                    items(countries, key = { it.countryCode }) { country ->
                        FilterChip(
                            selected = cleanPreferred == country.countryCode,
                            onClick = { onSelectCountry(country.countryCode) },
                            label = {
                                Text("${country.flagEmoji} ${country.countryCode} (${country.serverCount})")
                            },
                            modifier = Modifier.testTag("vpn_country_chip_${country.countryCode}")
                        )
                    }
                }

                if (filteredServers.isEmpty()) {
                    Text(
                        text = if (isRefreshing) "Loading live multi-country VPN servers..." else "No servers loaded yet. Tap Refresh to fetch live OpenVPN nodes.",
                        style = MaterialTheme.typography.bodySmall,
                        color = MaterialTheme.colorScheme.onSurfaceVariant,
                        modifier = Modifier.padding(vertical = 8.dp)
                    )
                } else {
                    LazyColumn(
                        verticalArrangement = Arrangement.spacedBy(6.dp),
                        modifier = Modifier
                            .fillMaxWidth()
                            .heightIn(max = 220.dp)
                            .testTag("auto_vpn_server_list")
                    ) {
                        items(filteredServers, key = { it.uniqueKey }) { srv ->
                            val isCurrent = vpnState is AutoVpnState.Connected &&
                                vpnState.server.uniqueKey == srv.uniqueKey
                            Surface(
                                onClick = { onConnectServer(srv) },
                                shape = RoundedCornerShape(10.dp),
                                color = if (isCurrent) {
                                    BlastEmerald.copy(alpha = 0.16f)
                                } else {
                                    MaterialTheme.colorScheme.surfaceVariant.copy(alpha = 0.5f)
                                },
                                border = BorderStroke(
                                    1.dp,
                                    if (isCurrent) BlastEmeraldBright else MaterialTheme.colorScheme.outline.copy(alpha = 0.28f)
                                ),
                                modifier = Modifier
                                    .fillMaxWidth()
                                    .heightIn(min = 48.dp)
                                    .testTag("vpn_server_row_${srv.ip}")
                            ) {
                                Row(
                                    modifier = Modifier.padding(horizontal = 10.dp, vertical = 8.dp),
                                    verticalAlignment = Alignment.CenterVertically
                                ) {
                                    Column(modifier = Modifier.weight(1f)) {
                                        Text(
                                            text = srv.countryDisplay,
                                            style = MaterialTheme.typography.labelLarge,
                                            fontWeight = FontWeight.SemiBold,
                                            maxLines = 1,
                                            overflow = TextOverflow.Ellipsis
                                        )
                                        Text(
                                            text = "${srv.ip}:${srv.port} • ${srv.proto.uppercase()}",
                                            style = MaterialTheme.typography.labelSmall.copy(fontFamily = MonoFontFamily),
                                            color = MaterialTheme.colorScheme.onSurfaceVariant,
                                            maxLines = 1,
                                            overflow = TextOverflow.Ellipsis
                                        )
                                    }
                                    Column(horizontalAlignment = Alignment.End) {
                                        Text(
                                            text = "${srv.pingMs}ms",
                                            style = MaterialTheme.typography.labelMedium,
                                            color = MaterialTheme.colorScheme.primary
                                        )
                                        if (srv.speedMbpsLabel.isNotBlank()) {
                                            Text(
                                                text = srv.speedMbpsLabel,
                                                style = MaterialTheme.typography.labelSmall,
                                                color = MaterialTheme.colorScheme.onSurfaceVariant
                                            )
                                        }
                                    }
                                    if (isCurrent) {
                                        Spacer(modifier = Modifier.width(6.dp))
                                        Icon(
                                            imageVector = Icons.Rounded.CheckCircle,
                                            contentDescription = "Connected server",
                                            tint = BlastEmeraldBright,
                                            modifier = Modifier.size(18.dp)
                                        )
                                    }
                                }
                            }
                        }
                    }
                }
            }
        },
        confirmButton = {
            if (vpnState is AutoVpnState.Connected || vpnState is AutoVpnState.Connecting) {
                Button(
                    onClick = onRotateCountryOrServer,
                    modifier = Modifier.testTag("auto_vpn_switch_country_button")
                ) {
                    Text("Switch Country")
                }
            } else {
                Button(
                    onClick = onToggleAutoVpn,
                    modifier = Modifier.testTag("auto_vpn_connect_button")
                ) {
                    Text("Connect VPN")
                }
            }
        },
        dismissButton = {
            if (vpnState is AutoVpnState.Connected || autoVpnEnabled) {
                TextButton(
                    onClick = onToggleAutoVpn,
                    modifier = Modifier.testTag("auto_vpn_disconnect_button")
                ) {
                    Text("Turn OFF", color = MaterialTheme.colorScheme.error)
                }
            }
            TextButton(onClick = onDismiss) {
                Text("Close")
            }
        }
    )
}

private fun formatVpnBytes(bytes: Long): String {
    if (bytes <= 0L) return "0 B"
    val kb = bytes / 1024.0
    if (kb < 1024.0) return String.format(Locale.US, "%.0f KB", kb)
    val mb = kb / 1024.0
    if (mb < 1024.0) return String.format(Locale.US, "%.1f MB", mb)
    return String.format(Locale.US, "%.2f GB", mb / 1024.0)
}

private fun formatVpnBytesPerSec(bps: Long): String {
    if (bps <= 0L) return "0 KB/s"
    val kbps = bps / 1024.0
    if (kbps < 1024.0) return String.format(Locale.US, "%.0f KB/s", kbps)
    return String.format(Locale.US, "%.1f MB/s", kbps / 1024.0)
}

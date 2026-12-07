package com.example

import android.content.Context
import android.content.Intent
import android.content.pm.PackageInstaller
import android.os.Build
import android.os.Bundle
import android.webkit.CookieManager
import androidx.activity.ComponentActivity
import androidx.activity.compose.setContent
import androidx.activity.enableEdgeToEdge
import androidx.activity.viewModels
import com.example.ui.components.BlastBrowserScreen
import com.example.ui.theme.BlastBrowserTheme
import com.example.viewmodel.BrowserViewModel
import com.example.viewmodel.PinnedLinksViewModel

class MainActivity : ComponentActivity() {

    private val browserViewModel: BrowserViewModel by viewModels()
    private val pinnedLinksViewModel: PinnedLinksViewModel by viewModels()

    override fun onCreate(savedInstanceState: Bundle?) {
        super.onCreate(savedInstanceState)
        enableEdgeToEdge()

        handleViewIntent(intent)

        setContent {
            BlastBrowserTheme {
                BlastBrowserScreen(
                    browserViewModel = browserViewModel,
                    pinnedLinksViewModel = pinnedLinksViewModel
                )
            }
        }
    }

    override fun onNewIntent(intent: Intent) {
        super.onNewIntent(intent)
        setIntent(intent)
        handleViewIntent(intent)
    }

    override fun onResume() {
        super.onResume()
        browserViewModel.refreshUtlsCaStatus()
        browserViewModel.refreshSystemPermissions()
    }

    override fun onPause() {
        super.onPause()
        runCatching { CookieManager.getInstance().flush() }
    }

    private fun handleViewIntent(intent: Intent?) {
        when (intent?.action) {
            Intent.ACTION_VIEW -> {
                val url = intent.dataString
                if (!url.isNullOrBlank()) {
                    browserViewModel.handleIncomingExternalUrl(url)
                }
            }
            ACTION_AUTOMATION_SIGNUP -> {
                val url = intent.getStringExtra(EXTRA_AUTOMATION_URL).orEmpty()
                    .ifBlank { TelegramActivity.INSTAGRAM_SIGNUP_URL }
                browserViewModel.openAutomationSignupUrl(url)
            }
            ACTION_AUTOMATION_OTP_READY -> {
                browserViewModel.notifyAutomationOtpReady()
            }
            actionCloneInstallStatus(this) -> {
                val status = intent.getIntExtra(PackageInstaller.EXTRA_STATUS, PackageInstaller.STATUS_FAILURE)
                val message = intent.getStringExtra(PackageInstaller.EXTRA_STATUS_MESSAGE)
                val confirmIntent = if (Build.VERSION.SDK_INT >= Build.VERSION_CODES.TIRAMISU) {
                    intent.getParcelableExtra(Intent.EXTRA_INTENT, Intent::class.java)
                } else {
                    @Suppress("DEPRECATION")
                    intent.getParcelableExtra(Intent.EXTRA_INTENT)
                }
                val pkgId = intent.getStringExtra(EXTRA_CLONE_PACKAGE_ID).orEmpty()
                val label = intent.getStringExtra(EXTRA_CLONE_LABEL).orEmpty()
                if (status == PackageInstaller.STATUS_PENDING_USER_ACTION && confirmIntent != null) {
                    runCatching {
                        startActivity(confirmIntent)
                    }.onFailure { err ->
                        browserViewModel.onCloneInstallResult(
                            status = PackageInstaller.STATUS_FAILURE,
                            message = err.message ?: "Could not open installer prompt",
                            packageId = pkgId,
                            appLabel = label
                        )
                    }
                } else {
                    browserViewModel.onCloneInstallResult(
                        status = status,
                        message = message,
                        packageId = pkgId,
                        appLabel = label
                    )
                }
            }
        }
    }

    companion object {
        const val ACTION_AUTOMATION_SIGNUP = "com.aistudio.multibrowser.m7x4kp.ACTION_AUTOMATION_SIGNUP"
        const val ACTION_AUTOMATION_OTP_READY = "com.aistudio.multibrowser.m7x4kp.ACTION_AUTOMATION_OTP_READY"
        const val ACTION_RETURN_FROM_TELEGRAM = "com.aistudio.multibrowser.m7x4kp.ACTION_RETURN_FROM_TELEGRAM"
        const val EXTRA_AUTOMATION_URL = "extra_automation_url"
        const val EXTRA_CLONE_PACKAGE_ID = "extra_clone_package_id"
        const val EXTRA_CLONE_LABEL = "extra_clone_label"

        fun actionCloneInstallStatus(context: Context): String =
            "${context.packageName}.ACTION_CLONE_INSTALL_STATUS"
    }
}

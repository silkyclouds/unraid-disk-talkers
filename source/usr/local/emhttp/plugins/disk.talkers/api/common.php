<?php
declare(strict_types=1);

const DISK_TALKERS_PLUGIN = 'disk.talkers';
const DISK_TALKERS_CONFIG_PATH = '/boot/config/plugins/disk.talkers/disk.talkers.cfg';
const DISK_TALKERS_PYTHON_PLUGIN_NAME = 'python3 (3.8 or newer)';
const DISK_TALKERS_PYTHON_PLUGIN_SUPPORT_URL = '';
const DISK_TALKERS_UNRAID_PATH = '/usr/local/sbin:/usr/sbin:/sbin:/usr/local/bin:/usr/bin:/bin';

function disk_talkers_defaults(): array {
    return [
        'SERVICE' => 'enable',
        'POLL_INTERVAL' => '5',
        'RECENT_WINDOW' => '300',
        'MAX_TALKERS' => '5',
        'STATE_FILE' => '/tmp/disk.talkers/state.json',
        'LOG_FILE' => '/var/log/disk.talkers.log',
        'HISTORY_FILE' => '/boot/config/plugins/disk.talkers/history.sqlite3',
        'HISTORY_SAMPLE_INTERVAL' => '300',
        'HDD_POWER_MIN_W' => '6',
        'HDD_POWER_MAX_W' => '9',
        'CURRENCY_SYMBOL' => '€',
        'ELECTRICITY_TARIFF_MODE' => 'single',
        'ELECTRICITY_SINGLE_RATE' => '0.0',
        'ELECTRICITY_PEAK_RATE' => '0.0',
        'ELECTRICITY_OFFPEAK_RATE' => '0.0',
        'ELECTRICITY_OFFPEAK_START' => '22:00',
        'ELECTRICITY_OFFPEAK_END' => '07:00',
        'SHOW_MAIN_SHORTCUT' => '1',
    ];
}

function read_plugin_cfg(string $path = DISK_TALKERS_CONFIG_PATH): array {
    $config = [];
    if (!is_file($path)) {
        return $config;
    }

    foreach (file($path, FILE_IGNORE_NEW_LINES | FILE_SKIP_EMPTY_LINES) as $line) {
        $line = trim($line);
        if ($line === '' || $line[0] === '#') {
            continue;
        }

        $parts = explode('=', $line, 2);
        if (count($parts) !== 2) {
            continue;
        }

        $key = trim($parts[0]);
        $value = trim($parts[1]);
        $value = trim($value, "\"'");
        $config[$key] = $value;
    }

    return $config;
}

function disk_talkers_settings_payload(array $config): array {
    $defaults = disk_talkers_defaults();
    $merged = array_merge($defaults, $config);

    return [
        'poll_interval' => max(1, (int) $merged['POLL_INTERVAL']),
        'recent_window' => max(30, (int) $merged['RECENT_WINDOW']),
        'max_talkers' => max(1, (int) $merged['MAX_TALKERS']),
        'history_sample_interval' => max(60, (int) $merged['HISTORY_SAMPLE_INTERVAL']),
        'hdd_power_min_w' => max(0.0, (float) $merged['HDD_POWER_MIN_W']),
        'hdd_power_max_w' => max(0.0, (float) $merged['HDD_POWER_MAX_W']),
        'currency_symbol' => (string) $merged['CURRENCY_SYMBOL'],
        'electricity_tariff_mode' => in_array($merged['ELECTRICITY_TARIFF_MODE'], ['single', 'dual'], true) ? $merged['ELECTRICITY_TARIFF_MODE'] : 'single',
        'electricity_single_rate' => max(0.0, (float) $merged['ELECTRICITY_SINGLE_RATE']),
        'electricity_peak_rate' => max(0.0, (float) $merged['ELECTRICITY_PEAK_RATE']),
        'electricity_offpeak_rate' => max(0.0, (float) $merged['ELECTRICITY_OFFPEAK_RATE']),
        'electricity_offpeak_start' => (string) $merged['ELECTRICITY_OFFPEAK_START'],
        'electricity_offpeak_end' => (string) $merged['ELECTRICITY_OFFPEAK_END'],
        'show_main_shortcut' => ($merged['SHOW_MAIN_SHORTCUT'] ?? '1') === '1',
    ];
}

function write_plugin_cfg(array $config, string $path = DISK_TALKERS_CONFIG_PATH): void {
    $defaults = disk_talkers_defaults();
    $merged = array_merge($defaults, $config);
    $order = array_keys($defaults);
    $lines = [];

    foreach ($order as $key) {
        $value = (string) ($merged[$key] ?? $defaults[$key]);
        $lines[] = sprintf('%s="%s"', $key, str_replace('"', '\"', $value));
    }

    foreach ($merged as $key => $value) {
        if (in_array($key, $order, true)) {
            continue;
        }
        $lines[] = sprintf('%s="%s"', $key, str_replace('"', '\"', (string) $value));
    }

    file_put_contents($path, implode(PHP_EOL, $lines) . PHP_EOL, LOCK_EX);
}

function disk_talkers_find_python3(): string {
    $path = trim((string) shell_exec('PATH=' . escapeshellarg(DISK_TALKERS_UNRAID_PATH) . ' command -v python3 2>/dev/null'));
    return $path;
}

function disk_talkers_dependency_payload(): array {
    return [
        'name' => DISK_TALKERS_PYTHON_PLUGIN_NAME,
        'reason' => 'python3 binary not found on the Unraid host',
        'support_url' => DISK_TALKERS_PYTHON_PLUGIN_SUPPORT_URL,
        'install_hint' => 'Another plugin may already provide python3. If not, search Community Applications for "python", install a plugin that provides python3, then refresh this page.',
    ];
}

function disk_talkers_dependency_blocked_response(array $config): array {
    return [
        'ok' => true,
        'dependency_blocked' => true,
        'generated_at' => gmdate(DATE_ATOM),
        'collector_mode' => 'dependency-blocked',
        'dependency' => disk_talkers_dependency_payload(),
        'warnings' => [],
        'mount_audit' => [],
        'array_talkers' => [],
        'disks' => [],
        'history' => [
            'default_period' => 'daily',
            'periods' => new stdClass(),
        ],
        'settings' => disk_talkers_settings_payload($config),
    ];
}

function disk_talkers_payload_is_dependency_blocked(array $payload): bool {
    return !empty($payload['dependency_blocked']) || (!empty($payload['collector_mode']) && $payload['collector_mode'] === 'dependency-blocked');
}

// Plugins that install python3 and are no longer supported, by their /boot/config/plugins folder.
const DISK_TALKERS_PYTHON_END_OF_SUPPORT = [
    'dwpython' => ['name' => 'Python 3 for UNRAID', 'date' => '2026-11-30'],
];

// Where python3 comes from: a Python Toolkit wrapper, a package record of pkgtools (and the plugin folder or
// /boot/extra the package was installed from), or unknown. Read-only; cached until python3 or the packages change.
function disk_talkers_python_provider(string $pythonPath): array {
    $resolved = realpath($pythonPath) ?: $pythonPath;
    $packagesDir = '/var/lib/pkgtools/packages';
    $toolkitInstances = '/boot/config/plugins/python.toolkit/instances.json';
    $cacheFile = '/tmp/disk.talkers/python-provider.json';
    $key = implode('|', [$pythonPath, $resolved, (string) @filemtime($resolved), (string) @filemtime($packagesDir),
        (string) @filemtime($toolkitInstances), is_file('/boot/config/plugins/dwpython.plg') ? '1' : '0']);
    $cached = is_file($cacheFile) ? json_decode((string) file_get_contents($cacheFile), true) : null;
    if (is_array($cached) && ($cached['key'] ?? '') === $key) {
        return $cached;
    }

    $provider = [
        'key' => $key,
        'path' => $pythonPath,
        'resolved' => $resolved,
        'version' => trim((string) shell_exec(escapeshellarg($pythonPath) . ' --version 2>&1')),
        'kind' => 'unknown',
        'owner' => 'unknown source',
        'package' => '',
        'location' => '',
        'end_of_support' => '',
    ];

    $handle = @fopen($resolved, 'r');
    $marker = $handle ? [fgets($handle, 256), (string) fgets($handle, 256)][1] : '';
    if ($handle) {
        fclose($handle);
    }
    if (preg_match('/^# python\.toolkit:([a-f0-9]{8}):python$/', rtrim($marker), $match) === 1) {
        $instances = json_decode((string) @file_get_contents($toolkitInstances), true);
        $provider['kind'] = 'python-toolkit';
        $provider['owner'] = 'Python Toolkit instance ' . ($instances[$match[1]]['name'] ?? $match[1]);
    } else {
        $wanted = array_unique(["\n" . ltrim($resolved, '/') . "\n", "\n" . ltrim($pythonPath, '/') . "\n"]);
        foreach (glob($packagesDir . '/*') ?: [] as $record) {
            $text = (string) @file_get_contents($record);
            foreach ($wanted as $needle) {
                if (strpos($text, $needle) === false) {
                    continue;
                }
                $provider['package'] = basename($record);
                if (preg_match('/^PACKAGE LOCATION:\s*(\S+)/m', $text, $location) === 1) {
                    $provider['location'] = $location[1];
                }
                break 2;
            }
        }
        if ($provider['package'] !== '') {
            $provider['kind'] = 'package';
            $provider['owner'] = 'package ' . $provider['package'];
            if (preg_match('#^/boot/config/plugins/([^/]+)/#', $provider['location'], $plugin) === 1) {
                $provider['kind'] = 'plugin';
                $provider['owner'] = $plugin[1] . ' plugin';
                $eos = DISK_TALKERS_PYTHON_END_OF_SUPPORT[$plugin[1]] ?? null;
                if ($eos !== null) {
                    $provider['owner'] = $eos['name'] . ' plugin';
                    $provider['end_of_support'] = $eos['date'];
                }
            } elseif (strpos($provider['location'], '/boot/extra/') === 0) {
                $provider['kind'] = 'boot-extra';
                $provider['owner'] = '/boot/extra package ' . $provider['package'];
            }
        } elseif (is_file('/boot/config/plugins/dwpython.plg')) {
            $provider['kind'] = 'plugin';
            $provider['owner'] = DISK_TALKERS_PYTHON_END_OF_SUPPORT['dwpython']['name'] . ' plugin';
            $provider['end_of_support'] = DISK_TALKERS_PYTHON_END_OF_SUPPORT['dwpython']['date'];
        }
    }

    @mkdir(dirname($cacheFile), 0755, true);
    @file_put_contents($cacheFile, json_encode($provider, JSON_UNESCAPED_SLASHES), LOCK_EX);
    return $provider;
}

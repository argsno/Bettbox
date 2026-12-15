part of '../controller.dart';

extension AppControllerProxies on AppController {
  List<Group> getCurrentGroups() {
    return _ref.read(currentGroupsStateProvider.select((state) => state.value));
  }

  String getRealTestUrl(String? url) {
    return _ref.read(getRealTestUrlProvider(url));
  }

  int getProxiesColumns() {
    return _ref.read(getProxiesColumnsProvider);
  }

  dynamic addSortNum() {
    _ref.read(delayDataSourceProvider.notifier).flush();
    return _ref.read(sortNumProvider.notifier).add();
  }

  String? getCurrentGroupName() {
    final currentGroupName = _ref.read(
      currentProfileProvider.select((state) => state?.currentGroupName),
    );
    return currentGroupName;
  }

  ProxyCardState getProxyCardState(String proxyName) {
    return resolveProxyCardState(
      _ref.read(groupsProvider),
      _ref.read(selectedMapProvider),
      ProxyCardState(proxyName: proxyName),
    );
  }

  String? getSelectedProxyName(String groupName) {
    return _ref.read(getSelectedProxyNameProvider(groupName));
  }

  void updateCurrentGroupName(String groupName) {
    final profile = _ref.read(currentProfileProvider);
    if (profile == null || profile.currentGroupName == groupName) {
      return;
    }
    setProfile(profile.copyWith(currentGroupName: groupName));
  }

  Future<void> updateGroups() {
    return _coreLifecycleLock.synchronized(_updateGroups);
  }

  Future<({List<Group> groups, Set<String> avoided})>
  _retryGetProxiesSnapshot() async {
    for (var attempt = 0; attempt < _kGroupRetryDelays.length; attempt++) {
      if (attempt > 0) {
        await Future.delayed(_kGroupRetryDelays[attempt]);
      }
      final snapshot = await clashCore.getProxiesSnapshot();
      if (snapshot.groups.isNotEmpty) return snapshot;
    }
    return (groups: const <Group>[], avoided: const <String>{});
  }

  void _handleUpdateGroupsError(int generation, dynamic e) {
    if (generation != _coreGeneration) {
      return;
    }
    final currentGroups = _ref.read(groupsProvider);
    final isInitialLoad = currentGroups.isEmpty;
    final maxRetryRounds = isInitialLoad ? 6 : 4;
    final retryDelay = isInitialLoad
        ? const Duration(seconds: 2)
        : const Duration(seconds: 3);
    if (currentGroups.isNotEmpty) {
      commonPrint.warn('Update groups failed: $e');
      return;
    }

    if (_updateGroupsRetryCount >= maxRetryRounds) {
      _updateGroupsRetryCount = 0;
      return;
    }
    _updateGroupsRetryCount++;
    _updateGroupsRetryTimer?.cancel();
    _updateGroupsRetryTimer = Timer(retryDelay, () {
      if (generation != _coreGeneration) return;
      Zone.root.run(() {
        unawaited(updateGroups());
      });
    });
  }

  Future<void> _updateGroups() async {
    if (_isUpdatingGroups) {
      commonPrint.debug('Update groups busy, skipped');
      return;
    }
    _isUpdatingGroups = true;
    final generation = _coreGeneration;

    try {
      final currentGroups = _ref.read(groupsProvider);

      final snapshot = await _retryGetProxiesSnapshot();
      final newGroups = snapshot.groups;

      if (newGroups.isEmpty) {
        _handleUpdateGroupsError(
          generation,
          'getProxiesGroups returned empty after inner retries',
        );
        return;
      }
      _ref.read(avoidedProxiesProvider.notifier).value = snapshot.avoided;

      try {
        final activeMode = await clashCore.getMode();
        final currentMode = _ref.read(patchClashConfigProvider).mode;
        if (activeMode != currentMode) {
          if (DateTime.now().difference(_lastModeChangeTime) >
              const Duration(seconds: 2)) {
            _ref
                .read(patchClashConfigProvider.notifier)
                .updateState((state) => state.copyWith(mode: activeMode));
            if (activeMode == Mode.global) {
              updateCurrentGroupName(GroupName.GLOBAL.name);
            }
            addCheckIpNumDebounce();
          }
        }
      } catch (e) {
        commonPrint.warn('Sync mode failed: $e');
      }

      final currentProfile = _ref.read(currentProfileProvider);
      if (currentProfile != null) {
        final selectedMap = Map<String, String>.from(
          currentProfile.selectedMap,
        );
        bool hasChanged = false;

        for (final newGroup in newGroups) {
          final oldGroup = currentGroups.firstWhereOrNull(
            (g) => g.name == newGroup.name,
          );
          if (oldGroup != null &&
              newGroup.type == GroupType.Selector &&
              newGroup.now != oldGroup.now) {
            if (selectedMap[newGroup.name] != newGroup.realNow) {
              selectedMap[newGroup.name] = newGroup.realNow;
              hasChanged = true;
            }
          }
        }

        if (hasChanged) {
          _ref
              .read(profilesProvider.notifier)
              .setProfile(currentProfile.copyWith(selectedMap: selectedMap));
        }
      }

      if (currentGroups.isNotEmpty) {
        bool activeProxyChanged = false;
        for (final newGroup in newGroups) {
          final oldGroup = currentGroups.firstWhereOrNull(
            (g) => g.name == newGroup.name,
          );
          if (oldGroup != null && oldGroup.now != newGroup.now) {
            activeProxyChanged = true;
            break;
          }
        }
        if (activeProxyChanged) {
          addCheckIpNumDebounce();
        }
      }

      _applyManagedProxiesStyle();
      applyListIconStyle(newGroups);

      if (!listEquals(currentGroups, newGroups)) {
        _ref.read(groupsProvider.notifier).value = newGroups;
      }
      _updateGroupsRetryCount = 0;
      _updateGroupsRetryTimer?.cancel();
      _updateGroupsRetryTimer = null;
      return;
    } catch (e) {
      _handleUpdateGroupsError(generation, e);
    } finally {
      _isUpdatingGroups = false;
    }
  }

  void _applyManagedProxiesStyle() {
    final profile = _ref.read(currentProfileProvider);
    if (profile == null || !profile.isManaged || profile.managedStyleApplied) {
      return;
    }
    _ref
        .read(profilesProvider.notifier)
        .updateProfile(
          profile.id,
          (state) => state.copyWith(managedStyleApplied: true),
        );
    _ref.read(proxiesStyleSettingProvider.notifier).updateState((state) {
      return state.copyWith(
        type: ProxiesType.list,
        iconStyle: ProxiesIconStyle.icon,
        hasCustomizedStyle: true,
      );
    });
  }

  void applyListIconStyle([List<Group>? groups]) {
    final style = _ref.read(proxiesStyleSettingProvider);
    if (style.hasCustomizedStyle || style.type != ProxiesType.list) return;
    final List<Group> current = groups ?? _ref.read(groupsProvider);
    if (!current.any((group) => group.icon.trim().isNotEmpty)) return;
    _ref.read(proxiesStyleSettingProvider.notifier).updateState((state) {
      return state.copyWith(
        iconStyle: ProxiesIconStyle.icon,
        hasCustomizedStyle: true,
      );
    });
  }

  Future<void> changeProxy({
    required String groupName,
    required String proxyName,
  }) async {
    await clashCore.changeProxy(
      ChangeProxyParams(groupName: groupName, proxyName: proxyName),
    );
    if (_closeConnectionsOnSwitch) {
      await clashCore.closeGroupConnections(groupName);
    }
    addCheckIp();
  }

  Future<void> setProxyAvoided(String proxyName, bool avoided) async {
    final prev = _ref.read(avoidedProxiesProvider);
    final optimistic = Set<String>.from(prev);
    if (avoided) {
      optimistic.add(proxyName);
    } else {
      optimistic.remove(proxyName);
    }
    _ref.read(avoidedProxiesProvider.notifier).value = optimistic;
    try {
      await clashCore.setProxyAvoided(proxyName, avoided);
      await updateGroups();
    } catch (e) {
      _ref.read(avoidedProxiesProvider.notifier).value = prev;
      commonPrint.warn('Set proxy avoided failed: $e');
    }
  }

  void setDelay(Delay delay) {
    _ref.read(delayDataSourceProvider.notifier).setDelay(delay);
  }

  int? getTrayProxyDelay({required String proxyName, String? testUrl}) {
    return _ref.read(getDelayProvider(proxyName: proxyName, testUrl: testUrl));
  }

  Future<List<Proxy>> getSortProxies({
    required List<Proxy> proxies,
    required ProxiesSortType sortType,
    required String groupName,
    String? testUrl,
  }) async {
    if (sortType == ProxiesSortType.stability) {
      try {
        final ranking = await clashCore
            .getDelayRanking(_ref.read(delayRankTargetsProvider(groupName)))
            .timeout(const Duration(seconds: 2));
        return sortProxiesByRanking(proxies, ranking);
      } catch (_) {
        return proxies;
      }
    }
    if (sortType != ProxiesSortType.delay) {
      return sortProxies(proxies, sortType);
    }
    final delayOf = createDelayLookup(
      groups: _ref.read(groupsProvider),
      selectedMap: _ref.read(selectedMapProvider),
      delayMap: _ref.read(delayDataSourceProvider),
      defaultTestUrl: _ref.read(appSettingProvider).testUrl,
      overrideTestUrl: _ref.read(appSettingProvider).overrideTestUrl,
    );
    return sortProxies(
      proxies,
      sortType,
      delayOf: (proxyName) => delayOf(proxyName, testUrl),
    );
  }

  void updateCurrentSelectedMap(String groupName, String proxyName) {
    final currentProfile = _ref.read(currentProfileProvider);
    if (currentProfile != null &&
        currentProfile.selectedMap[groupName] != proxyName) {
      final SelectedMap selectedMap = Map.from(currentProfile.selectedMap)
        ..[groupName] = proxyName;
      _ref
          .read(profilesProvider.notifier)
          .setProfile(currentProfile.copyWith(selectedMap: selectedMap));
    }
  }

  void updateCurrentUnfoldSet(Set<String> value) {
    final currentProfile = _ref.read(currentProfileProvider);
    if (currentProfile == null) {
      return;
    }
    _ref
        .read(profilesProvider.notifier)
        .setProfile(currentProfile.copyWith(unfoldSet: value));
  }

  void changeMode(Mode mode) {
    _lastModeChangeTime = DateTime.now();
    _ref
        .read(patchClashConfigProvider.notifier)
        .updateState((state) => state.copyWith(mode: mode));
    if (mode == Mode.global) {
      updateCurrentGroupName(GroupName.GLOBAL.name);
    }
    if (system.isLinux && globalState.backgroundMode.value) {
      unawaited(updateClashConfig());
    } else {
      updateClashConfigDebounce();
    }
    updateGroupsDebounce();
    addCheckIpNumDebounce();
  }

  void updateMode() {
    final mode = _ref.read(patchClashConfigProvider).mode;
    changeMode(Mode.values[(mode.index + 1) % Mode.values.length]);
  }
}

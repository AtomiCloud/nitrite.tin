def helm_watch(landscape, platform, service, t):

    ns = platform
    release = platform + "-" + service

    extraVals = []
    if t == 'local':
        extraVals = [
            'tags.active=false',
        ]
    elif t == 'cluster':
        extraVals = [
            'tags.active=true',
        ]
    else:
        fail('Unknown type: ' + t)
    watch_file('infra/api_chart')
    watch_file('infra/migration_chart')
    watch_file('infra/root_chart')
    watch_file('infra/dev_chart')
    


    local_resource(
        'update-build-helm',
        cmd='helm dependency update ./infra/root_chart',
        deps=[
            './infra/root_chart/Chart.lock',
            './infra/chart/**/*.*'
        ]
    )

    # zinc + helium for local runs live in infra/dev_chart (their root-charts are not
    # published, so they must not be dependencies of the deploy chart)
    local_resource(
        'update-build-helm-dev',
        cmd='helm dependency update ./infra/dev_chart',
        deps=['./infra/dev_chart/Chart.yaml']
    )

    local_resource(
        'sync-configuration',
        cmd='./scripts/local/config-sync.sh',
        deps = [
            './App/Config/**/*.*',
        ]
    )   
    
    k8s_yaml(
        helm('./infra/root_chart',
            name = release,
            namespace = ns,
            values = [
                './infra/root_chart/values.yaml',
                './infra/root_chart/values.' + landscape + '.yaml',
            ],
            set = extraVals

        )
    )
    k8s_yaml(
        helm('./infra/dev_chart',
            name = release + '-dev',
            namespace = ns,
            values = [
                './infra/dev_chart/values.yaml',
                './infra/dev_chart/values.' + landscape + '.yaml',
            ],
        )
    )

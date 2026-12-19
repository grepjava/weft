"""Run the same verified HTTP workload twice in opposite orders."""

from bench.fastapi_accelerate import ROUTES, Case, accelerate, compare, dispatch_workload, index_routes

from . import install


def main():
    baseline, _ = dispatch_workload()
    index_routes(accelerate(baseline))
    prototype, _ = dispatch_workload()
    compiled = install(prototype)
    if compiled != ('/', '/user/{id}', '/json'):
        raise RuntimeError(f'Unexpected native routes: {compiled}')
    cases = [*ROUTES[:2], Case('GET /json', b'{"hello":"world"}')]
    targets = [('Indexed', baseline), ('Native', prototype)]
    compare([*targets, *reversed(targets)], cases)


if __name__ == '__main__':
    main()

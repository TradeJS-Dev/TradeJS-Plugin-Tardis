import type { DataProviderPlugin, ExecutionArchive } from '@tradejs/types';
import * as plugin from '@tradejs/plugin-tardis';
plugin satisfies DataProviderPlugin;
declare const archive: ExecutionArchive;
archive satisfies plugin.Archive;

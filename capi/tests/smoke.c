/* Loads the library from C and starts a host with options that are not a
 * HostOptions: the request must complete once, as an encoded error. */
#include "orcher_core.h"
#include <stdio.h>
int main(void) {
  if (orcher_abi_version() != ORCHER_ABI_VERSION) return 1;
  OrcherRuntime *rt = orcher_runtime_new(1);
  if (orcher_log_level(4) != 4) return 3;
  OrcherDone done[4];
  uint8_t bad = 0xff;
  orcher_host_start(rt, 7, &bad, 1);
  size_t n = 0;
  while (n == 0) n = orcher_wait(rt, done, 4, 1000);
  printf("id=%llu status=%lld len=%zu handle=%p\n", (unsigned long long)done[0].id, (long long)done[0].status, done[0].len, (void*)done[0].handle);
  orcher_bytes_free(done[0].ptr, done[0].len);
  orcher_runtime_free(rt);
  return done[0].status == ORCHER_ERROR ? 0 : 2;
}

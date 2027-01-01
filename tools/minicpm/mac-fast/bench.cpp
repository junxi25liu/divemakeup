// Fixed synthetic text, LES top-8. An inference check, not a duplex speed estimate.
#include "llama.h"
#include "ggml-backend.h"
#include <chrono>
#include <cstdio>
#include <cstdlib>
#include <cmath>
#include <string>
#include <vector>
using Clock = std::chrono::steady_clock;
static double ms(Clock::time_point t) {
    return std::chrono::duration<double,std::milli>(Clock::now()-t).count();
}
int main(int argc, char **argv) {
    if (argc!=3) return 2;
    const int window=std::atoi(argv[2]);
    llama_backend_init();
    auto gpu=ggml_backend_dev_by_type(GGML_BACKEND_DEVICE_TYPE_GPU);
#ifdef __APPLE__
    if (!gpu || !llama_supports_gpu_offload()) { std::fprintf(stderr,"Metal GPU unavailable\n"); return 3; }
#endif
    auto mp=llama_model_default_params();
    mp.n_gpu_layers=gpu ? 99:0;
    mp.use_extra_bufts=true;
    mp.moe_slot_bank=256;
    mp.moe_decode_window=window;
    mp.les2_profile="off";
    auto model=llama_model_load_from_file(argv[1],mp);
    if(!model) return 4;
    auto cp=llama_context_default_params();
    cp.n_threads=4; cp.n_threads_batch=4;
    cp.n_ctx=1024; cp.n_batch=256; cp.n_ubatch=256;
    auto ctx=llama_init_from_model(model,cp);
    if(!ctx) return 5;
    std::printf("device=%s window=%d top_k=%d\n",gpu?ggml_backend_dev_name(gpu):"CPU",window,llama_n_expert_used(ctx));
    auto vocab=llama_model_get_vocab(model);
    std::string text;
    for(int i=0;i<8;i++) text+="请读出画面中的数字，然后解释下一步操作。";
    std::vector<llama_token> ids(256);
    int n=llama_tokenize(vocab,text.data(),int(text.size()),ids.data(),int(ids.size()),true,true);
    if(n<1||n>256)return 6;
    for(int r=0;r<4;r++){
        llama_memory_clear(llama_get_memory(ctx),true);
        auto begin=Clock::now();
        if(llama_decode(ctx,llama_batch_get_one(ids.data(),n)))return 7;
        llama_synchronize(ctx);
        auto pre=ms(begin);
        auto start=Clock::now();
        for(int i=0;i<24;i++){
            llama_token id=ids[(i+1)%n];
            if(llama_decode(ctx,llama_batch_get_one(&id,1)))return 8;
            const float *v=llama_get_logits_ith(ctx,-1);
            if(!v || !std::isfinite(v[42]))return 9;
        }
        llama_synchronize(ctx);
        std::printf("%s %d prefill=%d tokens %.1f ms decode=%.2f tokens/s\n",r?"trial":"warmup",r,n,pre,24000./ms(start));
        std::fflush(stdout);
    }
    llama_free(ctx); llama_model_free(model); llama_backend_free();
}

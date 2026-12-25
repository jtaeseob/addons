FROM ghcr.io/t0bst4r/home-assistant-matter-hub-addon:3.0.4

# HA 2026.12부터 X-Ingress-Path와 X-Forwarded-Prefix가 함께 와서 경로가 두 번 붙는 문제 수정:
# X-Ingress-Path가 있으면 X-Forwarded-Prefix는 무시
RUN F="$(npm root -g)/home-assistant-matter-hub/dist/backend/cli.js" \
 && sed -i 's/if (!(forwardedPrefix in req\.headers)) {/if (!(forwardedPrefix in req.headers) || ingressPath in req.headers) {/' "$F" \
 && [ "$(grep -cF 'forwardedPrefix in req.headers) || ingressPath in req.headers' "$F")" = "1" ]

COPY migrate-and-run.sh /migrate-and-run.sh
RUN chmod +x /migrate-and-run.sh

CMD ["/migrate-and-run.sh"]

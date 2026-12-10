"""Workflow Archi-Volt : mail mensuel de prevention securite routiere.

Chaque execution :
1. Determine le mois en cours et selectionne la ressource du mois
   (podcast "Mecanique d'un accident", episodes 1 a 10 de janvier a octobre,
   puis affiche campagne en novembre et atelier en decembre).
2. Envoie le mail a la liste de diffusion via le SMTP IONOS
   (smtp.ionos.fr:587, authentification via les secrets IONOS_SMTP_USER /
   IONOS_SMTP_PASSWORD).

Notes techniques :
- mode "" (vide) : production - envoi aux destinataires de l'input.
- mode "TEST" : envoi uniquement a l'expediteur, objet prefixe [TEST].
- input.episode : force le numero de ressource (1-12) pour les tests.
- input.destinataires : liste d'adresses ; vide = liste par defaut DEF_DESTINATAIRES.
"""

import asyncio
import os
import smtplib
from datetime import datetime, timedelta, timezone
from email.message import EmailMessage

import mistralai.workflows as workflows
from pydantic import BaseModel

SMTP_HOST = os.environ.get("SMTP_HOST", "smtp.ionos.fr")
SMTP_PORT = int(os.environ.get("SMTP_PORT", "587"))
EXPEDITEUR = os.environ.get("EXPEDITEUR", "david@archi-volt.eu")
LIEN = os.environ.get(
    "LIEN_RESSOURCES",
    "https://www.securite-routiere.gouv.fr/sinspirer-et-agir/nos-ressources-pour-vous-accompagner",
)
# Destinataires par defaut : remplaces par l'input du schedule si fourni.
DEF_DESTINATAIRES = [EXPEDITEUR]


class MailInput(BaseModel):
    """Entree du workflow (fournie par le schedule)."""

    mode: str = ""  # "" = production, "TEST" = envoi a l'expediteur seul
    episode: int = 0  # 1-12 ; 0 = mois en cours
    destinataires: list = DEF_DESTINATAIRES  # adresses email


RESSOURCES = [
    {
        "objet": "Securite routiere - votre episode du mois : La dangereuse victoire de Jonathan",
        "corps": (
            "Bonjour a tous,\n"
            "\n"
            "Pour demarrer l'annee en securite, je vous invite a ecouter l'episode 1 du podcast << Mecanique d'un accident >>, conte par Fabrice Drouelle (la voix d'Affaires sensibles sur France Inter) : \"La dangereuse victoire de Jonathan\".\n"
            "\n"
            "Un ticket oublie, une victoire inattendue... et les bonnes resolutions s'envolent ! Rentrer tot, Jonathan se l'etait promis. Il fera pourtant la fete jusqu'au bout de la nuit. Son accident, a l'aube, se sera noue bien avant : entre pression du groupe et difficulte a renoncer, l'episode decrypte avec Julien Cestac (psychologie sociale, Universite Gustave Eiffel) l'enchainement de ces petites incitations a aller au-dela du raisonnable.\n"
            "\n"
            "Rien de plus parlant pour nos deplacements professionnels, notamment apres un repas d'equipe ou un evenement client. Une vingtaine de minutes d'ecoute, parfait pour un trajet.\n"
            "\n"
            "A ecouter ici : " + LIEN + "\n"
            "\n"
            "Bonne route,\n"
            "David"
        ),
    },
    {
        "objet": "Securite routiere - votre episode du mois : Un heureux evenement ?",
        "corps": (
            "Bonjour a tous,\n"
            "\n"
            "Mois 2 de notre rendez-vous prevention : l'episode 2 du podcast \"Mecanique d'un accident\", \"Un heureux evenement ?\".\n"
            "\n"
            "Un jeune pere en route vers la maternite, un grand-pere heureux d'accueillir son petit-fils... et un instant d'inattention qui balaye tout. Fabrice Drouelle et Emmanuel Lagarde (INSERM) decryptent un danger trop meconnu : le vagabondage mental au volant, cette tete ailleurs qui ruine les plus belles journees.\n"
            "\n"
            "Nous connaissons tous les trajets ou la charge de travail nous suit dans l'habitacle. Cet episode donne des cles concretes pour revenir a la route.\n"
            "\n"
            "Une vingtaine de minutes, parfait pour un trajet : " + LIEN + "\n"
            "\n"
            "Bonne route,\n"
            "David"
        ),
    },
    {
        "objet": "Securite routiere - votre episode du mois : Un brouillard de cannabis",
        "corps": (
            "Bonjour a tous,\n"
            "\n"
            "Episode 3 de \"Mecanique d'un accident\" : \"Un brouillard de cannabis\".\n"
            "\n"
            "Un jeune couple, du cannabis et un mysterieux felin. Certains pensent que ca rend cool, mais un joint sur la route perturbe dangereusement les reflexes et l'attention. Avec Nicolas Simon (addictologie, hopital de la Timone), l'episode demontre le danger de minimiser les effets du cannabis sur la conduite - et rappelle que cela engage notre responsabilite aussi hors du travail.\n"
            "\n"
            "Une vingtaine de minutes : " + LIEN + "\n"
            "\n"
            "Bonne route,\n"
            "David"
        ),
    },
    {
        "objet": "Securite routiere - votre episode du mois : Ivre de jalousie",
        "corps": (
            "Bonjour a tous,\n"
            "\n"
            "Episode 4 de \"Mecanique d'un accident\" : \"Ivre de jalousie\".\n"
            "\n"
            "Un bouquet de roses, un rival imaginaire... quand les emotions et l'alcool sont au volant, il n'y a plus vraiment de conducteur. Fabrice Drouelle et Stephane Buffat (laboratoire d'accidentologie) suivent la journee chaotique d'un homme depasse par ses tourments interieurs, et rappellent que le seul taux fiable est zero.\n"
            "\n"
            "La preuve qu'un accident se prepare bien avant de prendre la route.\n"
            "\n"
            "Une vingtaine de minutes : " + LIEN + "\n"
            "\n"
            "Bonne route,\n"
            "David"
        ),
    },
    {
        "objet": "Securite routiere - votre episode du mois : Surchauffe dans l'habitacle",
        "corps": (
            "Bonjour a tous,\n"
            "\n"
            "Episode 5 de \"Mecanique d'un accident\" : \"Surchauffe dans l'habitacle\".\n"
            "\n"
            "Par une belle journee d'ete, William veut terminer sa tournee rapidement, trop rapidement. Tournee stressante, chaleur, detour agacant... mille contrarietes font le creuset d'un seul geste : un tourne-a-gauche impulsif et aveugle. Avec Thierry Serre (Laboratoire des Mecanismes d'Accidents), l'episode explore l'impact de la charge mentale au volant.\n"
            "\n"
            "Un sujet qui nous parle tous, entre deux reunions ou en fin de semaine chargee.\n"
            "\n"
            "Une vingtaine de minutes : " + LIEN + "\n"
            "\n"
            "Bonne route,\n"
            "David"
        ),
    },
    {
        "objet": "Securite routiere - votre episode du mois : Les yeux grand fermes",
        "corps": (
            "Bonjour a tous,\n"
            "\n"
            "Episode 6 de \"Mecanique d'un accident\" : \"Les yeux grand fermes\".\n"
            "\n"
            "La lutte sans merci entre une aide-soignante harrasssee et le sommeil. Au volant, ce dernier est un adversaire imbattable. Avec Damien Leger (centre du sommeil, Hotel-Dieu), l'episode nous eveille aux dangers de la somnolence au volant alors que le manque de sommeil est devenu un veritable phenomene de societe.\n"
            "\n"
            "Avant un long trajet, y compris pour rejoindre un client ou rentrer d'une mission : la vraie question est de savoir si on est en etat de conduire.\n"
            "\n"
            "Une vingtaine de minutes : " + LIEN + "\n"
            "\n"
            "Bonne route,\n"
            "David"
        ),
    },
    {
        "objet": "Securite routiere - votre episode du mois : L'ordre et le chaos",
        "corps": (
            "Bonjour a tous,\n"
            "\n"
            "Episode 7 de \"Mecanique d'un accident\" : \"L'ordre et le chaos\".\n"
            "\n"
            "La terrible rencontre entre un couple de motards tres prevoyants et un fetard irresponsable. Avec Julien Cestac, l'episode s'interroge sur la valorisation de la prise de risque chez les jeunes hommes, et surtout sur l'incapacite que l'on a parfois a dire non a un conducteur alcoolise qui vous met en danger de mort.\n"
            "\n"
            "Savoir refuser de monter a bord, savoir proposer un retour securise : une competence qui sauve des vies.\n"
            "\n"
            "Une vingtaine de minutes : " + LIEN + "\n"
            "\n"
            "Bonne route,\n"
            "David"
        ),
    },
    {
        "objet": "Securite routiere - votre episode du mois : Le corps ici, la tete ailleurs",
        "corps": (
            "Bonjour a tous,\n"
            "\n"
            "Episode 8 de \"Mecanique d'un accident\" : \"Le corps ici, la tete ailleurs\".\n"
            "\n"
            "Chloe semble au volant de sa voiture, mais en realite elle est ailleurs : sous anxiolytiques, obsedee par ses soucis, son attention est flottante et ses reflexes amoindris. Avec Anne-Marie Gallot (conseillere sante aupres de la deleguee interministerielle), l'episode explore l'impact des medicaments sur la conduite.\n"
            "\n"
            "Un rappel utile : certains medicaments courants contre-indiquent la conduite, y compris pour des deplacements professionnels.\n"
            "\n"
            "Une vingtaine de minutes : " + LIEN + "\n"
            "\n"
            "Bonne route,\n"
            "David"
        ),
    },
    {
        "objet": "Securite routiere - votre episode du mois : Mortel texto",
        "corps": (
            "Bonjour a tous,\n"
            "\n"
            "Rentree oblige : l'episode 9 de \"Mecanique d'un accident\" tombe a pic, \"Mortel texto\".\n"
            "\n"
            "Un artiste suspendu aux reactions de son public, un cycliste soucieux de sa moyenne. Cinq secondes : le temps qu'il faut pour lire un irresistibile message de felicitations. Cinq secondes sans regarder la route. Avec Emmanuel Lagarde (INSERM), l'episode montre qu'on ne peut jamais faire correctement deux choses a la fois, comme telephoner et conduire.\n"
            "\n"
            "Le vrai reflexe pro : le message peut attendre, la route non.\n"
            "\n"
            "Une vingtaine de minutes : " + LIEN + "\n"
            "\n"
            "Bonne route,\n"
            "David"
        ),
    },
    {
        "objet": "Securite routiere - votre episode du mois : La belle voiture du beau-pere",
        "corps": (
            "Bonjour a tous,\n"
            "\n"
            "Episode 10 de \"Mecanique d'un accident\" : \"La belle voiture du beau-pere\".\n"
            "\n"
            "Un jeune homme s'empare du bolide de son beau-pere, l'occasion d'epater sa copine. Avec Marie-Axelle Granie (universite Gustave Eiffel), l'episode explore l'impact trop meconnu des stereotypes de genre sur la route : la conduite \"virile\" est une conduite a risque, et ce n'est pas une fatalite.\n"
            "\n"
            "Dernier episode de la serie, et une belle occasion de relire nos propres habitudes au volant.\n"
            "\n"
            "Une vingtaine de minutes : " + LIEN + "\n"
            "\n"
            "Bonne route,\n"
            "David"
        ),
    },
    {
        "objet": "Securite routiere - votre ressource du mois : l'affiche telephone",
        "corps": (
            "Bonjour a tous,\n"
            "\n"
            "Apres les 10 episodes du podcast, ce mois-ci je vous propose une ressource a afficher : la campagne d'affichage de la Securite routiere sur le telephone au volant.\n"
            "\n"
            "\"Votre bureau, maintenant, c'est un peu ici, un peu chez vous... Mais jamais dans votre voiture.\" L'affiche existe en version statique et animee, personnalisable avec le logo Archi-Volt, a afficher au bureau ou a partager.\n"
            "\n"
            "A telecharger ici : " + LIEN + "\n"
            "\n"
            "Bonne route,\n"
            "David"
        ),
    },
    {
        "objet": "Securite routiere - votre ressource du mois : l'atelier Mecanique d'un accident",
        "corps": (
            "Bonjour a tous,\n"
            "\n"
            "Pour finir l'annee, une ressource pour agir : l'atelier \"Mecanique d'un accident\", un atelier ludique de sensibilisation ou les participants reconstituent en groupe les quelques heures ayant precede un accident de la route, a partir des recits du podcast, avec des scenarios proches de la realite des deplacements professionnels.\n"
            "\n"
            "Accessible a des groupes de 3 a 6 personnes, avec tutoriel video et kits telechargeables. Une belle idee pour une session d'equipe.\n"
            "\n"
            "Tout est ici : " + LIEN + "\n"
            "\n"
            "Bonne route, et bonnes fetes de fin d'annee,\n"
            "David"
        ),
    },
]


def _mois_courant_paris() -> int:
    """Numero du mois (1-12) a l'heure de Paris (UTC+1 / UTC+2)."""
    now = datetime.now(timezone.utc) + timedelta(hours=2)
    return now.month


def _selectionner(episode: int) -> dict:
    idx = (episode - 1) if 1 <= episode <= 12 else _mois_courant_paris()
    idx = (idx - 1) % 12
    return RESSOURCES[idx]


@workflows.activity(
    start_to_close_timeout=timedelta(seconds=120),
    retry_policy_max_attempts=2,
)
async def envoyer_mail(mode: str, destinataires: list, ressource: dict) -> dict:
    """Envoie le mail via le SMTP IONOS (STARTTLS, port 587)."""

    user = os.environ["IONOS_SMTP_USER"]
    password = os.environ["IONOS_SMTP_PASSWORD"]

    objet = ressource["objet"]
    corps = ressource["corps"]
    if mode == "TEST":
        objet = "[TEST] " + objet
        destinataires = [EXPEDITEUR]

    def _run() -> dict:
        msg = EmailMessage()
        msg["From"] = f"David Huguet (Archi-Volt) <{EXPEDITEUR}>"
        msg["To"] = ", ".join(destinataires)
        msg["Subject"] = objet
        msg.set_content(corps)
        with smtplib.SMTP(SMTP_HOST, SMTP_PORT, timeout=60) as smtp:
            smtp.starttls()
            smtp.login(user, password)
            refused = smtp.send_message(msg)
        return {"refuses": list(refused.keys()) if refused else []}

    resultat = await asyncio.to_thread(_run)
    return {
        "objet": objet,
        "destinataires": destinataires if mode != "TEST" else [EXPEDITEUR],
        **resultat,
    }


@workflows.workflow.define(
    name="securite-routiere",
    workflow_display_name="Prevention securite routiere -> mail mensuel",
    workflow_description=(
        "Mail mensuel de prevention securite routiere pour l'equipe Archi-Volt : "
        "met en avant une ressource du site de la Securite routiere (podcast "
        "Mecanique d'un accident, affiches, atelier) et l'envoie par mail via "
        "le SMTP IONOS."
    ),
)
class SecuriteRoutiereWorkflow:
    @workflows.workflow.entrypoint
    async def run(self, input: MailInput) -> dict:
        ressource = _selectionner(input.episode)
        destinataires = input.destinataires or DEF_DESTINATAIRES
        resultat = await envoyer_mail(input.mode, destinataires, ressource)
        return {
            "envoye": True,
            "mode": input.mode or "production",
            **resultat,
            "apercu": ressource["corps"][:200],
        }
